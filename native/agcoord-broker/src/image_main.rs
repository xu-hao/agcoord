//! Fixed-argument local-image sandbox entrypoint (`/usr/libexec/agcoord/agcoord-image`).
//!
//! Enters a fresh unprivileged user, mount, and IPC namespace while keeping the host PID
//! namespace and memory cgroup v2 so signals, cancellation, and `memory.max` accounting work
//! transparently. Always mounts a `tmpfs`-backed `overlayfs` rootfs inside the caller's cgroup;
//! only the opted-in `/usr/libexec/agcoord/agcoord-image-bwrap` entrypoint with `--bwrap` bind-mounts
//! AGCoord's root-owned static `/usr/libexec/agcoord/nested-bwrap/usr/bin/bwrap` at
//! `/usr/bin/bwrap` and locks `/usr`, `/usr/bin`, and `/usr/bin/bwrap` against rename/write via
//! kernel VFS bind-mounts.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ffi::{CString, OsString};
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

const NAME: &str = "agcoord-image";
const IMPLEMENTATION: &str = "rust-native";
const VERSION: &str = env!("CARGO_PKG_VERSION");
const BUILD: &str = env!("AGCOORD_BUILD_ID");
const TARGET: &str = env!("AGCOORD_TARGET");

#[cfg(not(debug_assertions))]
const RELEASE_IMAGE_BWRAP_EXE: &str = "/usr/libexec/agcoord/agcoord-image-bwrap";
const DEFAULT_NESTED_BWRAP_DIR: &str = "/usr/libexec/agcoord/nested-bwrap";
const WORKSPACE_MOUNT: &str = "/workspace";
const CACHE_MOUNT: &str = "/cache";
/// Read-only sandbox directory, relative to the root, for files AGCoord provides to a job.
const RUNTIME_DIR: &str = "run/agcoord";
const BATCH_ATTRIBUTION_NAME: &str = "batch-attribution.json";
const RESULT_CACHE_CREDENTIALS_NAME: &str = "result-cache-client.json";
/// The fixed sandbox path of the workstation's result-cache client key, whatever its host path.
const RESULT_CACHE_CREDENTIALS_MOUNT: &str = "/run/agcoord/result-cache-client.json";
const RESULT_CACHE_CREDENTIALS_ENV: &str = "GOOGLE_APPLICATION_CREDENTIALS";
const EXCLUDED_WRITABLE_HOME_PREFIXES: &[&str] = &[
    WORKSPACE_MOUNT,
    "/tmp",
    "/var/tmp",
    CACHE_MOUNT,
    "/dev",
    "/proc",
    "/sys",
];

const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;
const PR_CAPBSET_DROP: libc::c_int = 24;
const PR_SET_NO_NEW_PRIVS: libc::c_int = 38;
const PR_SET_PDEATHSIG: libc::c_int = 1;
const PR_CAP_AMBIENT: libc::c_int = 47;
const PR_CAP_AMBIENT_CLEAR_ALL: libc::c_ulong = 4;

const MOUNT_ATTR_RDONLY: u64 = 0x0000_0001;
const MOUNT_ATTR_NOSUID: u64 = 0x0000_0002;
const MOUNT_ATTR_NODEV: u64 = 0x0000_0004;
const MOUNT_ATTR_NOEXEC: u64 = 0x0000_0008;
const AT_EMPTY_PATH: libc::c_uint = 0x1000;
const AT_RECURSIVE: libc::c_uint = 0x8000;
const SYS_MOUNT_SETATTR: libc::c_long = 442;
const NS_GET_PARENT: libc::Ioctl = 0xb702;
const NS_GET_NSTYPE: libc::Ioctl = 0xb703;
const IDMAP_DEV_FILE_BYTES: &[u8] = b".agcoord-bwrap-idmap\0";
const IDMAP_MAX_REQUEST_BYTES: usize = 512;

#[repr(C)]
struct MountAttr {
    attr_set: u64,
    attr_clr: u64,
    propagation: u64,
    userns_fd: u64,
}

#[repr(C)]
struct CapabilityHeader {
    version: u32,
    pid: libc::c_int,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct CapabilityData {
    effective: u32,
    permitted: u32,
    inheritable: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Config {
    rootfs: PathBuf,
    workspace: PathBuf,
    scratch: PathBuf,
    uid: u32,
    gid: u32,
    chdir: String,
    env: BTreeMap<String, String>,
    caches: BTreeMap<String, PathBuf>,
    masks: Vec<String>,
    result_cache_credentials: Option<PathBuf>,
    batch_attribution_file: Option<PathBuf>,
    json_status_fd: Option<RawFd>,
    die_with_parent: bool,
    enable_bwrap: bool,
    read_only_rootfs: bool,
    probe_only: bool,
    nested_bwrap_dir: PathBuf,
    command: Vec<String>,
}

fn identity_json() -> String {
    format!(
        "{{\"name\":\"{}\",\"version\":\"{}\",\"implementation\":\"{}\",\"build\":\"{}\",\"target\":\"{}\"}}",
        NAME, VERSION, IMPLEMENTATION, BUILD, TARGET
    )
}

fn validate_cache_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name == "." || name == ".." {
        return Err(format!("invalid cache name {name:?}"));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
    {
        return Err(format!("invalid cache name {name:?}"));
    }
    Ok(())
}

fn validate_mask_rel(rel: &str) -> Result<String, String> {
    if rel.is_empty() || rel.starts_with('/') || rel.contains('\0') {
        return Err(format!("invalid workspace mask path {rel:?}"));
    }
    let mut parts = Vec::new();
    for segment in rel.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(format!("invalid workspace mask path {rel:?}"));
        }
        parts.push(segment);
    }
    Ok(parts.join("/"))
}

fn validate_real_dir(path: &Path, label: &str) -> Result<PathBuf, String> {
    if !path.is_absolute() {
        return Err(format!(
            "{label} must be an absolute path: {}",
            path.display()
        ));
    }
    let meta = fs::symlink_metadata(path)
        .map_err(|err| format!("cannot inspect {label} {}: {err}", path.display()))?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(format!(
            "{label} {} must be a real directory (not a symlink)",
            path.display()
        ));
    }
    Ok(path.to_path_buf())
}

/// Accept the one host file the sandbox may receive: an absolute, regular, non-symlink file.
fn validate_result_cache_credentials(raw: &str) -> Result<PathBuf, String> {
    let path = Path::new(raw);
    if raw.contains('\0') || !path.is_absolute() {
        return Err(format!(
            "--result-cache-credentials must be an absolute host path: {raw:?}"
        ));
    }
    let meta = fs::symlink_metadata(path)
        .map_err(|err| format!("cannot inspect result-cache credentials {raw}: {err}"))?;
    if !meta.file_type().is_file() {
        return Err(format!(
            "result-cache credentials {raw} must be a regular file (not a symlink)"
        ));
    }
    Ok(path.to_path_buf())
}

fn parse_env_pair(raw: &str) -> Result<(String, String), String> {
    let Some((name, val)) = raw.split_once('=') else {
        return Err(format!("--env value must be NAME=VALUE: {raw:?}"));
    };
    if name.is_empty() || name.contains('\0') || val.contains('\0') {
        return Err(format!("invalid --env entry {raw:?}"));
    }
    Ok((name.to_owned(), val.to_owned()))
}

fn parse_cache_pair(raw: &str) -> Result<(String, PathBuf), String> {
    let Some((name, path)) = raw.split_once('=') else {
        return Err(format!("--cache value must be NAME=PATH: {raw:?}"));
    };
    validate_cache_name(name)?;
    if path.contains('\0') {
        return Err("cache path contains NUL".to_owned());
    }
    let verified = validate_real_dir(Path::new(path), &format!("cache directory {name}"))?;
    Ok((name.to_owned(), verified))
}

fn read_overflow_id(path: &str) -> u32 {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .unwrap_or(65534)
}

fn parse_single_nonroot_identity_extent(
    map_text: &str,
    expected_id: u32,
    overflow_id: u32,
) -> bool {
    let mut extents = map_text.lines().filter(|l| !l.trim().is_empty());
    let Some(first) = extents.next() else {
        return false;
    };
    if extents.next().is_some() {
        return false;
    }
    let parts: Vec<&str> = first.split_whitespace().collect();
    if parts.len() != 3 {
        return false;
    }
    let (Ok(inner), Ok(lower), Ok(count)) = (
        parts[0].parse::<u32>(),
        parts[1].parse::<u32>(),
        parts[2].parse::<u32>(),
    ) else {
        return false;
    };
    count == 1
        && inner == expected_id
        && inner != 0
        && lower != 0
        && inner != overflow_id
        && lower != overflow_id
}

fn trusted_root_ids_for_maps(
    uid_map: &str,
    gid_map: &str,
    caller_uid: u32,
    caller_gid: u32,
    overflow_uid: u32,
    overflow_gid: u32,
) -> (u32, u32) {
    // Inside broker-isolated tmpfs user namespaces (`<uid> <uid> 1`), host 0:0 is unmapped and
    // appears to `stat()` as the kernel overflow IDs rather than 0:0.
    if parse_single_nonroot_identity_extent(uid_map, caller_uid, overflow_uid)
        && parse_single_nonroot_identity_extent(gid_map, caller_gid, overflow_gid)
    {
        (overflow_uid, overflow_gid)
    } else {
        (0, 0)
    }
}

fn resolve_trusted_root_owner(caller_uid: u32, caller_gid: u32) -> (u32, u32) {
    let overflow_uid = read_overflow_id("/proc/sys/kernel/overflowuid");
    let overflow_gid = read_overflow_id("/proc/sys/kernel/overflowgid");
    let Ok(uid_map) = fs::read_to_string("/proc/self/uid_map") else {
        return (0, 0);
    };
    let Ok(gid_map) = fs::read_to_string("/proc/self/gid_map") else {
        return (0, 0);
    };
    trusted_root_ids_for_maps(
        &uid_map,
        &gid_map,
        caller_uid,
        caller_gid,
        overflow_uid,
        overflow_gid,
    )
}

fn verify_nested_bwrap_tree(dir: &Path, require_root_owner: bool) -> Result<(), String> {
    let dir = validate_real_dir(dir, "nested-bwrap root")?;
    let usr = validate_real_dir(&dir.join("usr"), "nested-bwrap usr")?;
    let usr_bin = validate_real_dir(&usr.join("bin"), "nested-bwrap usr/bin")?;
    let bwrap = usr_bin.join("bwrap");
    let caller_uid = unsafe { libc::geteuid() };
    let caller_gid = unsafe { libc::getegid() };
    let (expected_uid, expected_gid) = if require_root_owner {
        resolve_trusted_root_owner(caller_uid, caller_gid)
    } else {
        (0, 0)
    };
    let owner_label = if expected_uid == 0 && expected_gid == 0 {
        "root:root".to_owned()
    } else {
        format!("unmapped host root ({expected_uid}:{expected_gid})")
    };

    if require_root_owner && expected_uid != 0 {
        // When host root maps to overflow IDs inside a tmpfs userns, verify the running binary
        // and its parent libexec directory share the same unmapped host-root ownership.
        let exe = current_exe_path()?;
        let parent_dir = dir
            .parent()
            .ok_or_else(|| format!("{} has no parent directory", dir.display()))?;
        for anchor in [exe.as_path(), parent_dir] {
            let meta = fs::symlink_metadata(anchor)
                .map_err(|err| format!("cannot inspect {}: {err}", anchor.display()))?;
            if meta.uid() != expected_uid || meta.gid() != expected_gid {
                return Err(format!(
                    "{} must be owned by {owner_label} (found {}:{})",
                    anchor.display(),
                    meta.uid(),
                    meta.gid()
                ));
            }
            if meta.permissions().mode() & 0o022 != 0 {
                return Err(format!(
                    "{} must not be group/world writable",
                    anchor.display()
                ));
            }
        }
    }

    for entry in [&dir, &usr, &usr_bin] {
        let meta = fs::symlink_metadata(entry)
            .map_err(|err| format!("cannot inspect {}: {err}", entry.display()))?;
        if require_root_owner && (meta.uid() != expected_uid || meta.gid() != expected_gid) {
            return Err(format!(
                "{} must be owned by {owner_label} (found {}:{})",
                entry.display(),
                meta.uid(),
                meta.gid()
            ));
        }
        if !require_root_owner && meta.uid() != 0 && meta.uid() != caller_uid {
            return Err(format!(
                "{} has untrusted owner {}",
                entry.display(),
                meta.uid()
            ));
        }
        if meta.permissions().mode() & 0o022 != 0 {
            return Err(format!(
                "{} must not be group/world writable",
                entry.display()
            ));
        }
    }

    let bwrap_meta = fs::symlink_metadata(&bwrap)
        .map_err(|err| format!("cannot inspect {}: {err}", bwrap.display()))?;
    if bwrap_meta.file_type().is_symlink() || !bwrap_meta.is_file() {
        return Err(format!(
            "{} must be a real regular executable file",
            bwrap.display()
        ));
    }
    if require_root_owner && (bwrap_meta.uid() != expected_uid || bwrap_meta.gid() != expected_gid)
    {
        return Err(format!(
            "{} must be owned by {owner_label}",
            bwrap.display()
        ));
    }
    if !require_root_owner && bwrap_meta.uid() != 0 && bwrap_meta.uid() != caller_uid {
        return Err(format!(
            "{} has untrusted owner {}",
            bwrap.display(),
            bwrap_meta.uid()
        ));
    }
    let mode = bwrap_meta.permissions().mode();
    if mode & 0o022 != 0 {
        return Err(format!(
            "{} must not be group/world writable",
            bwrap.display()
        ));
    }
    if mode & 0o111 == 0 {
        return Err(format!("{} is not executable", bwrap.display()));
    }
    Ok(())
}

fn parse_args_for_exe(args: &[String], exe_path: &Path) -> Result<Option<Config>, String> {
    if matches!(args, [a, b] if a == "identity" && b == "--json") {
        return Ok(None);
    }

    let exe_name = exe_path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| "cannot resolve agcoord-image executable name".to_owned())?;
    let invoked_as_bwrap_entry = exe_name == "agcoord-image-bwrap";

    let mut rootfs: Option<PathBuf> = None;
    let mut workspace: Option<PathBuf> = None;
    let mut scratch: Option<PathBuf> = None;
    let mut uid: Option<u32> = None;
    let mut gid: Option<u32> = None;
    let mut chdir: Option<String> = None;
    let mut env = BTreeMap::new();
    let mut caches = BTreeMap::new();
    let mut masks = Vec::new();
    let mut mask_seen = BTreeSet::new();
    let mut result_cache_credentials: Option<PathBuf> = None;
    let mut batch_attribution_file: Option<PathBuf> = None;
    let mut json_status_fd: Option<RawFd> = None;
    let mut die_with_parent = false;
    let mut enable_bwrap = false;
    let mut read_only_rootfs = false;
    let mut probe_only = false;
    #[cfg_attr(not(debug_assertions), allow(unused_mut))]
    let mut nested_bwrap_dir: Option<PathBuf> = None;

    let mut index = 0usize;
    while index < args.len() {
        let arg = &args[index];
        if arg == "--" {
            index += 1;
            break;
        }
        let mut need_val = |flag: &str| -> Result<&str, String> {
            index += 1;
            args.get(index)
                .map(String::as_str)
                .ok_or_else(|| format!("{flag} requires an argument"))
        };
        match arg.as_str() {
            "--rootfs" => {
                if rootfs.is_some() {
                    return Err("--rootfs must be specified at most once".to_owned());
                }
                let raw = need_val("--rootfs")?;
                let dir = validate_real_dir(Path::new(raw), "rootfs")?;
                if dir == Path::new("/") {
                    return Err("--rootfs cannot be /".to_owned());
                }
                rootfs = Some(dir);
            }
            "--workspace" => {
                if workspace.is_some() {
                    return Err("--workspace must be specified at most once".to_owned());
                }
                let raw = need_val("--workspace")?;
                workspace = Some(validate_real_dir(Path::new(raw), "workspace")?);
            }
            "--scratch" => {
                if scratch.is_some() {
                    return Err("--scratch must be specified at most once".to_owned());
                }
                let raw = need_val("--scratch")?;
                scratch = Some(validate_real_dir(Path::new(raw), "scratch")?);
            }
            "--uid" => {
                if uid.is_some() {
                    return Err("--uid must be specified at most once".to_owned());
                }
                let raw = need_val("--uid")?;
                uid = Some(
                    raw.parse::<u32>()
                        .map_err(|_| format!("invalid --uid {raw:?}"))?,
                );
            }
            "--gid" => {
                if gid.is_some() {
                    return Err("--gid must be specified at most once".to_owned());
                }
                let raw = need_val("--gid")?;
                gid = Some(
                    raw.parse::<u32>()
                        .map_err(|_| format!("invalid --gid {raw:?}"))?,
                );
            }
            "--chdir" => {
                if chdir.is_some() {
                    return Err("--chdir must be specified at most once".to_owned());
                }
                let raw = need_val("--chdir")?;
                if !raw.starts_with('/') || raw.contains('\0') {
                    return Err(format!("--chdir must be a sandbox absolute path: {raw:?}"));
                }
                chdir = Some(raw.to_owned());
            }
            "--env" => {
                let raw = need_val("--env")?;
                let (k, v) = parse_env_pair(raw)?;
                if env.insert(k.clone(), v).is_some() {
                    return Err(format!("duplicate --env variable {k:?}"));
                }
            }
            "--cache" => {
                let raw = need_val("--cache")?;
                let (k, p) = parse_cache_pair(raw)?;
                if caches.insert(k.clone(), p).is_some() {
                    return Err(format!("duplicate --cache mount {k:?}"));
                }
            }
            "--mask-workspace" => {
                let raw = need_val("--mask-workspace")?;
                let clean = validate_mask_rel(raw)?;
                if mask_seen.insert(clean.clone()) {
                    masks.push(clean);
                }
            }
            "--result-cache-credentials" => {
                if result_cache_credentials.is_some() {
                    return Err(
                        "--result-cache-credentials must be specified at most once".to_owned()
                    );
                }
                let raw = need_val("--result-cache-credentials")?;
                result_cache_credentials = Some(validate_result_cache_credentials(raw)?);
            }
            "--batch-attribution-file" => {
                if batch_attribution_file.is_some() {
                    return Err(
                        "--batch-attribution-file must be specified at most once".to_owned()
                    );
                }
                let path = PathBuf::from(need_val("--batch-attribution-file")?);
                open_regular_file_fd(&path, "batch attribution file")?;
                batch_attribution_file = Some(path);
            }
            "--json-status-fd" => {
                if json_status_fd.is_some() {
                    return Err("--json-status-fd must be specified at most once".to_owned());
                }
                let raw = need_val("--json-status-fd")?;
                let fd = raw
                    .parse::<RawFd>()
                    .map_err(|_| format!("invalid --json-status-fd {raw:?}"))?;
                if fd <= 2 {
                    return Err(format!("--json-status-fd must be > 2 (got {fd})"));
                }
                // SAFETY: `fcntl(F_GETFD)` probes only whether `fd` is a valid open descriptor.
                if unsafe { libc::fcntl(fd, libc::F_GETFD) } < 0 {
                    return Err(format!(
                        "--json-status-fd {fd} is not an open file descriptor"
                    ));
                }
                json_status_fd = Some(fd);
            }
            "--die-with-parent" => die_with_parent = true,
            "--bwrap" => enable_bwrap = true,
            "--read-only-rootfs" => read_only_rootfs = true,
            "--probe" => probe_only = true,
            "--nested-bwrap-dir" => {
                #[cfg(not(debug_assertions))]
                {
                    let _ = need_val("--nested-bwrap-dir")?;
                    return Err(
                        "--nested-bwrap-dir is only accepted in debug test builds".to_owned()
                    );
                }
                #[cfg(debug_assertions)]
                {
                    if nested_bwrap_dir.is_some() {
                        return Err("--nested-bwrap-dir must be specified at most once".to_owned());
                    }
                    let raw = need_val("--nested-bwrap-dir")?;
                    nested_bwrap_dir = Some(PathBuf::from(raw));
                }
            }
            other => return Err(format!("unsupported option {other:?}")),
        }
        index += 1;
    }

    if enable_bwrap && !invoked_as_bwrap_entry {
        return Err("--bwrap is only permitted via agcoord-image-bwrap".to_owned());
    }
    if invoked_as_bwrap_entry && !enable_bwrap {
        return Err("agcoord-image-bwrap requires --bwrap".to_owned());
    }
    #[cfg(not(debug_assertions))]
    if enable_bwrap && exe_path != Path::new(RELEASE_IMAGE_BWRAP_EXE) {
        return Err(format!(
            "--bwrap requires installed executable {RELEASE_IMAGE_BWRAP_EXE} (got {})",
            exe_path.display()
        ));
    }

    let resolved_nested_bwrap_dir =
        nested_bwrap_dir.unwrap_or_else(|| PathBuf::from(DEFAULT_NESTED_BWRAP_DIR));
    if enable_bwrap {
        let require_root = cfg!(not(debug_assertions))
            || resolved_nested_bwrap_dir == Path::new(DEFAULT_NESTED_BWRAP_DIR);
        verify_nested_bwrap_tree(&resolved_nested_bwrap_dir, require_root)?;
    }

    if enable_bwrap && probe_only {
        return Err("--probe cannot be combined with --bwrap".to_owned());
    }

    if result_cache_credentials.is_some() {
        // The job finds the key only at its fixed sandbox path, never at a host path.
        match env.get(RESULT_CACHE_CREDENTIALS_ENV) {
            Some(value) if value != RESULT_CACHE_CREDENTIALS_MOUNT => {
                return Err(format!(
                    "--env {RESULT_CACHE_CREDENTIALS_ENV} must be \
                     {RESULT_CACHE_CREDENTIALS_MOUNT} with --result-cache-credentials"
                ));
            }
            Some(_) => {}
            None => {
                env.insert(
                    RESULT_CACHE_CREDENTIALS_ENV.to_owned(),
                    RESULT_CACHE_CREDENTIALS_MOUNT.to_owned(),
                );
            }
        }
    }

    let command = args[index..].to_vec();
    if probe_only {
        if !command.is_empty() {
            return Err("--probe does not accept a command after --".to_owned());
        }
    } else if command.is_empty() {
        return Err("sandbox command after -- is required".to_owned());
    }
    for part in &command {
        if part.contains('\0') {
            return Err("command argument contains NUL".to_owned());
        }
    }

    Ok(Some(Config {
        rootfs: rootfs.ok_or_else(|| "--rootfs is required".to_owned())?,
        workspace: workspace.ok_or_else(|| "--workspace is required".to_owned())?,
        scratch: scratch.ok_or_else(|| "--scratch is required".to_owned())?,
        uid: uid.ok_or_else(|| "--uid is required".to_owned())?,
        gid: gid.ok_or_else(|| "--gid is required".to_owned())?,
        chdir: chdir.ok_or_else(|| "--chdir is required".to_owned())?,
        env,
        caches,
        masks,
        result_cache_credentials,
        batch_attribution_file,
        json_status_fd,
        die_with_parent,
        enable_bwrap,
        read_only_rootfs,
        probe_only,
        nested_bwrap_dir: resolved_nested_bwrap_dir,
        command,
    }))
}

fn classify_writable_home_rel(raw_home: Option<&str>) -> Option<String> {
    let raw = raw_home?;
    if !raw.starts_with('/') || raw.contains('\0') {
        return None;
    }
    if raw.split('/').any(|seg| seg == "." || seg == "..") {
        return None;
    }
    let segments: Vec<&str> = raw.split('/').filter(|seg| !seg.is_empty()).collect();
    if segments.is_empty() {
        return None;
    }
    let rel = segments.join("/");
    let normalized = format!("/{rel}");
    if EXCLUDED_WRITABLE_HOME_PREFIXES
        .iter()
        .any(|prefix| normalized == *prefix || normalized.starts_with(&format!("{prefix}/")))
    {
        return None;
    }
    Some(rel)
}

fn inspect_host_rootfs_dir(rootfs_fd: RawFd, rel: &str) -> Result<Option<(OwnedFd, u32)>, String> {
    let segments: Vec<&str> = rel
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .collect();
    if segments.is_empty() || segments.contains(&"..") {
        return Err(format!("invalid HOME relative path {rel:?}"));
    }
    let mut current: Option<OwnedFd> = None;
    let mut last_mode: u32 = 0o755;
    for seg in &segments {
        let base = current.as_ref().map_or(rootfs_fd, AsRawFd::as_raw_fd);
        let c_seg = cstr(seg)?;
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: inspecting direct child entry without following symlinks.
        if unsafe { libc::fstatat(base, c_seg.as_ptr(), &mut st, libc::AT_SYMLINK_NOFOLLOW) } != 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::ENOENT) {
                return Ok(None);
            }
            return Err(format!("cannot inspect /{rel} ({seg}) in rootfs: {err}"));
        }
        let ftype = st.st_mode & libc::S_IFMT;
        if ftype == libc::S_IFLNK {
            return Err(format!("symlink along HOME path refused at /{rel} ({seg})"));
        }
        if ftype != libc::S_IFDIR {
            return Err(format!(
                "non-directory along HOME path refused at /{rel} ({seg})"
            ));
        }
        // SAFETY: `base` is valid and `c_seg` is NUL-terminated.
        let fd = unsafe {
            libc::openat(
                base,
                c_seg.as_ptr(),
                libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(errno_err(&format!("openat rootfs /{rel} ({seg})")));
        }
        let mut st2: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(fd, &mut st2) } != 0 {
            unsafe { libc::close(fd) };
            return Err(errno_err(&format!("fstat rootfs /{rel} ({seg})")));
        }
        if (st2.st_mode & libc::S_IFMT) != libc::S_IFDIR
            || st2.st_dev != st.st_dev
            || st2.st_ino != st.st_ino
        {
            unsafe { libc::close(fd) };
            return Err(format!(
                "rootfs HOME path /{rel} ({seg}) changed or is not a real directory"
            ));
        }
        last_mode = (st2.st_mode & 0o0777) | 0o700;
        current = Some(unsafe { OwnedFd::from_raw_fd(fd) });
    }
    Ok(Some((current.expect("non-empty segments"), last_mode)))
}

fn cstr(value: &str) -> Result<CString, String> {
    CString::new(value).map_err(|_| "unexpected NUL byte in path or argument".to_owned())
}

fn path_cstr(path: &Path) -> Result<CString, String> {
    CString::new(path.as_os_str().as_bytes())
        .map_err(|_| format!("unexpected NUL byte in path {}", path.display()))
}

fn errno_err(context: &str) -> String {
    format!("{context}: {}", io::Error::last_os_error())
}

fn write_all_fd(fd: RawFd, data: &[u8]) -> Result<(), String> {
    let mut offset = 0;
    while offset < data.len() {
        // SAFETY: `fd` is a caller-owned valid file descriptor and slice bounds are checked.
        let written =
            unsafe { libc::write(fd, data[offset..].as_ptr().cast(), data.len() - offset) };
        if written < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(format!("write failed: {err}"));
        }
        offset += written as usize;
    }
    Ok(())
}

fn open_path_fd(path: &Path, follow_symlinks: bool) -> Result<OwnedFd, String> {
    let c_path = path_cstr(path)?;
    let mut flags = libc::O_PATH | libc::O_CLOEXEC;
    if !follow_symlinks {
        flags |= libc::O_NOFOLLOW;
    }
    loop {
        // SAFETY: `c_path` is NUL-terminated.
        let fd = unsafe { libc::open(c_path.as_ptr(), flags) };
        if fd >= 0 {
            // SAFETY: `fd` is newly returned by `open`.
            return Ok(unsafe { OwnedFd::from_raw_fd(fd) });
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(format!("cannot open {}: {err}", path.display()));
        }
    }
}

/// Open an absolute path that names a regular file itself, never a symlink to one.
fn open_regular_file_fd(path: &Path, label: &str) -> Result<OwnedFd, String> {
    if !path.is_absolute() {
        return Err(format!(
            "{label} must be an absolute path: {}",
            path.display()
        ));
    }
    let fd = open_path_fd(path, false)?;
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is valid and `st` is initialized.
    if unsafe { libc::fstat(fd.as_raw_fd(), &mut st) } != 0 {
        return Err(errno_err(&format!("fstat {label} {}", path.display())));
    }
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return Err(format!(
            "{label} {} must be a regular file (not a symlink)",
            path.display()
        ));
    }
    Ok(fd)
}

fn openat_dir_or_create(root: RawFd, rel: &str, create_dir: bool) -> Result<OwnedFd, String> {
    let mut current: Option<OwnedFd> = None;
    let segments: Vec<&str> = rel
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .collect();
    if segments.contains(&"..") {
        return Err(format!("unsafe .. component in {rel:?}"));
    }
    if segments.is_empty() {
        let fd = unsafe {
            libc::openat(
                root,
                c".".as_ptr(),
                libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(errno_err("openat root"));
        }
        return Ok(unsafe { OwnedFd::from_raw_fd(fd) });
    }

    for (idx, seg) in segments.iter().enumerate() {
        let base = current.as_ref().map_or(root, |f| f.as_raw_fd());
        let c_seg = cstr(seg)?;
        let is_last = idx + 1 == segments.len();
        if create_dir {
            // SAFETY: `base` is an open directory fd and `c_seg` is a validated component.
            let _ = unsafe { libc::mkdirat(base, c_seg.as_ptr(), 0o755) };
        }
        let flags = libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        // SAFETY: `base` is valid and `c_seg` is NUL-terminated.
        let fd = unsafe { libc::openat(base, c_seg.as_ptr(), flags) };
        if fd < 0 {
            return Err(errno_err(&format!("openat {rel} ({seg})")));
        }
        // Verify segment type when traversing intermediate segments or expecting a dir.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `fd` is valid and `st` is initialized.
        if unsafe { libc::fstat(fd, &mut st) } != 0 {
            unsafe { libc::close(fd) };
            return Err(errno_err(&format!("fstat {rel} ({seg})")));
        }
        let ftype = st.st_mode & libc::S_IFMT;
        if ftype == libc::S_IFLNK {
            unsafe { libc::close(fd) };
            return Err(format!("symlink mount target refused at {rel} ({seg})"));
        }
        if (!is_last || create_dir) && ftype != libc::S_IFDIR {
            unsafe { libc::close(fd) };
            return Err(format!("expected directory at {rel} ({seg})"));
        }
        current = Some(unsafe { OwnedFd::from_raw_fd(fd) });
    }
    Ok(current.expect("non-empty path returned fd"))
}

fn ensure_regular_file_at(dir_fd: RawFd, name: &str) -> Result<OwnedFd, String> {
    let c_name = cstr(name)?;
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: inspecting direct child entry without following symlinks.
    if unsafe { libc::fstatat(dir_fd, c_name.as_ptr(), &mut st, libc::AT_SYMLINK_NOFOLLOW) } == 0 {
        let ftype = st.st_mode & libc::S_IFMT;
        if ftype == libc::S_IFDIR {
            return Err(format!("cannot overwrite directory {name}"));
        }
        if ftype != libc::S_IFREG {
            // SAFETY: removing non-regular entry inside confined overlay before mounting over it.
            if unsafe { libc::unlinkat(dir_fd, c_name.as_ptr(), 0) } != 0 {
                return Err(errno_err(&format!("unlink non-regular {name}")));
            }
        }
    } else {
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(libc::ENOENT) {
            return Err(format!("stat {name} failed: {err}"));
        }
    }
    // SAFETY: create regular placeholder file if absent so O_PATH open succeeds without EACCES.
    let created = unsafe {
        libc::openat(
            dir_fd,
            c_name.as_ptr(),
            libc::O_CREAT | libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o755,
        )
    };
    if created < 0 && io::Error::last_os_error().raw_os_error() != Some(libc::EACCES) {
        return Err(errno_err(&format!("ensure regular {name}")));
    }
    if created >= 0 {
        unsafe { libc::close(created) };
    }
    let fd = unsafe {
        libc::openat(
            dir_fd,
            c_name.as_ptr(),
            libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(errno_err(&format!("reopen regular {name}")));
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn ensure_file_node_confined(root: RawFd, rel: &str) -> Result<OwnedFd, String> {
    let trimmed = rel.trim_start_matches('/');
    let (parent_rel, file_name) = match trimmed.rsplit_once('/') {
        Some((p, f)) => (p, f),
        None => ("", trimmed),
    };
    if file_name.is_empty() || file_name == "." || file_name == ".." {
        return Err(format!("invalid file target {rel:?}"));
    }
    let parent = openat_dir_or_create(root, parent_rel, true)?;
    let c_name = cstr(file_name)?;
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: inspecting target entry directly without following symlinks.
    if unsafe {
        libc::fstatat(
            parent.as_raw_fd(),
            c_name.as_ptr(),
            &mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } == 0
        && (st.st_mode & libc::S_IFMT) == libc::S_IFLNK
    {
        // Replace rootfs symlinks such as /etc/resolv.conf before bind-mounting host file.
        // SAFETY: removing confined symlink inside writable overlay.
        if unsafe { libc::unlinkat(parent.as_raw_fd(), c_name.as_ptr(), 0) } != 0 {
            return Err(errno_err(&format!("unlink symlink {rel}")));
        }
    }
    // SAFETY: create regular placeholder file if missing.
    let created = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            c_name.as_ptr(),
            libc::O_CREAT | libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            0o444,
        )
    };
    if created < 0 {
        return Err(errno_err(&format!("ensure file {rel}")));
    }
    unsafe { libc::close(created) };
    // Re-open with O_PATH | O_NOFOLLOW.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            c_name.as_ptr(),
            libc::O_PATH | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(errno_err(&format!("reopen file {rel}")));
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn verify_same_inode(a: RawFd, b: RawFd, label: &str) -> Result<(), String> {
    let mut st_a: libc::stat = unsafe { std::mem::zeroed() };
    let mut st_b: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(a, &mut st_a) } != 0 || unsafe { libc::fstat(b, &mut st_b) } != 0 {
        return Err(errno_err(&format!("fstat verify {label}")));
    }
    if st_a.st_dev != st_b.st_dev || st_a.st_ino != st_b.st_ino {
        return Err(format!("mount source verification mismatch at {label}"));
    }
    Ok(())
}

fn mount_raw(
    source: Option<&CStrPath>,
    target: &CStrPath,
    fstype: Option<&CStrPath>,
    flags: libc::c_ulong,
    data: Option<&CStrPath>,
) -> io::Result<()> {
    let src = source.map_or(std::ptr::null(), |s| s.0.as_ptr());
    let tgt = target.0.as_ptr();
    let fs = fstype.map_or(std::ptr::null(), |s| s.0.as_ptr());
    let opt = data.map_or(std::ptr::null(), |s| s.0.as_ptr().cast());
    // SAFETY: all pointers are either null or NUL-terminated C strings live for the syscall.
    if unsafe { libc::mount(src, tgt, fs, flags, opt) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

struct CStrPath(CString);

impl CStrPath {
    fn from_fd(fd: RawFd) -> Self {
        Self(CString::new(format!("/proc/self/fd/{fd}")).expect("fd path has no NUL"))
    }
    fn from_str(s: &str) -> Result<Self, String> {
        Ok(Self(cstr(s)?))
    }
}

fn mount_setattr_fd(target_fd: RawFd, attr_set: u64, recursive: bool) -> io::Result<()> {
    let attr = MountAttr {
        attr_set,
        attr_clr: 0,
        propagation: 0,
        userns_fd: 0,
    };
    let flags = AT_EMPTY_PATH | if recursive { AT_RECURSIVE } else { 0 };
    // SAFETY: `MountAttr` matches kernel struct layout on Linux x86_64.
    let rc = unsafe {
        libc::syscall(
            SYS_MOUNT_SETATTR,
            target_fd,
            c"".as_ptr(),
            flags,
            &attr as *const MountAttr,
            std::mem::size_of::<MountAttr>(),
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn decode_mount_flags(options: &str) -> libc::c_ulong {
    let mut flags: libc::c_ulong = 0;
    for token in options.split(',') {
        match token {
            "ro" => flags |= libc::MS_RDONLY,
            "nosuid" => flags |= libc::MS_NOSUID,
            "nodev" => flags |= libc::MS_NODEV,
            "noexec" => flags |= libc::MS_NOEXEC,
            "noatime" => flags |= libc::MS_NOATIME,
            "nodiratime" => flags |= libc::MS_NODIRATIME,
            "relatime" => flags |= libc::MS_RELATIME,
            _ => {}
        }
    }
    flags
}

fn remount_ro_fallback(
    target_path: &str,
    add_flags: libc::c_ulong,
    recursive: bool,
) -> Result<(), String> {
    let mountinfo = fs::read_to_string("/proc/self/mountinfo")
        .map_err(|err| format!("cannot read /proc/self/mountinfo: {err}"))?;
    let mut mounts: Vec<(String, libc::c_ulong)> = Vec::new();
    for line in mountinfo.lines() {
        let mut parts = line.split_whitespace();
        let _id = parts.next();
        let _parent = parts.next();
        let _dev = parts.next();
        let _root = parts.next();
        let Some(mp) = parts.next() else {
            continue;
        };
        let Some(opts) = parts.next() else {
            continue;
        };
        if mp == target_path || (recursive && mp.starts_with(&format!("{target_path}/"))) {
            mounts.push((mp.to_owned(), decode_mount_flags(opts)));
        }
    }
    if mounts.is_empty() {
        return Err(format!("mountpoint {target_path} not found in mountinfo"));
    }
    for (mp, cur) in mounts {
        let target_c = CStrPath::from_str(&mp)?;
        let desired = cur | add_flags;
        if desired != cur
            && let Err(err) = mount_raw(
                Some(&CStrPath::from_str("none")?),
                &target_c,
                None,
                libc::MS_SILENT | libc::MS_BIND | libc::MS_REMOUNT | desired,
                None,
            )
            && !(recursive
                && matches!(
                    err.raw_os_error(),
                    Some(libc::EACCES | libc::EPERM | libc::EINVAL)
                )
                && mp != target_path)
        {
            return Err(format!("remount readonly failed at {mp}: {err}"));
        }
    }
    Ok(())
}

fn make_ro(
    target_fd: RawFd,
    fallback_path: &str,
    noexec: bool,
    recursive: bool,
) -> Result<(), String> {
    let mut attr_set = MOUNT_ATTR_RDONLY | MOUNT_ATTR_NOSUID | MOUNT_ATTR_NODEV;
    let mut legacy = libc::MS_RDONLY | libc::MS_NOSUID | libc::MS_NODEV;
    if noexec {
        attr_set |= MOUNT_ATTR_NOEXEC;
        legacy |= libc::MS_NOEXEC;
    }
    match mount_setattr_fd(target_fd, attr_set, recursive) {
        Ok(()) => Ok(()),
        Err(err) if err.raw_os_error() == Some(libc::ENOSYS) => {
            remount_ro_fallback(fallback_path, legacy, recursive)
        }
        Err(err)
            if recursive
                && matches!(
                    err.raw_os_error(),
                    Some(libc::EPERM | libc::EACCES | libc::EINVAL)
                ) =>
        {
            match mount_setattr_fd(target_fd, attr_set, false) {
                Ok(()) => {}
                Err(inner) if inner.raw_os_error() == Some(libc::ENOSYS) => {
                    remount_ro_fallback(fallback_path, legacy, false)?;
                }
                Err(inner) => {
                    return Err(format!("mount_setattr failed at {fallback_path}: {inner}"));
                }
            }
            remount_ro_fallback(fallback_path, legacy, true)
        }
        Err(err) => Err(format!("mount_setattr failed at {fallback_path}: {err}")),
    }
}

/// Bind `files` by name in a private read-only `RUNTIME_DIR` below `newroot`, each one writable
/// unless its flag asks for a read-only, non-executable mount.
///
/// The job can write each file in place. It cannot remove, rename, or replace one, or add
/// another, because the directory is read-only and each file is a mount point.
fn mount_runtime_files(newroot: RawFd, files: &[(&str, &OwnedFd, bool)]) -> Result<(), String> {
    let dir = openat_dir_or_create(newroot, RUNTIME_DIR, true)?;
    mount_raw(
        Some(&CStrPath::from_str("tmpfs")?),
        &CStrPath::from_fd(dir.as_raw_fd()),
        Some(&CStrPath::from_str("tmpfs")?),
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        Some(&CStrPath::from_str("mode=0755")?),
    )
    .map_err(|err| format!("mount /{RUNTIME_DIR} tmpfs failed: {err}"))?;
    let dir = openat_dir_or_create(newroot, RUNTIME_DIR, false)?;
    for (name, source, read_only) in files {
        let placeholder = ensure_regular_file_at(dir.as_raw_fd(), name)?;
        mount_raw(
            Some(&CStrPath::from_fd(source.as_raw_fd())),
            &CStrPath::from_fd(placeholder.as_raw_fd()),
            None,
            libc::MS_SILENT | libc::MS_BIND,
            None,
        )
        .map_err(|err| format!("bind /{RUNTIME_DIR}/{name} failed: {err}"))?;
        let mounted = openat_dir_or_create(dir.as_raw_fd(), name, false)?;
        verify_same_inode(
            source.as_raw_fd(),
            mounted.as_raw_fd(),
            &format!("/{RUNTIME_DIR}/{name}"),
        )?;
        if *read_only {
            make_ro(
                mounted.as_raw_fd(),
                &format!("/newroot/{RUNTIME_DIR}/{name}"),
                true,
                false,
            )?;
        }
    }
    make_ro(
        dir.as_raw_fd(),
        &format!("/newroot/{RUNTIME_DIR}"),
        true,
        false,
    )
}

fn drop_capabilities_and_nnp() -> Result<(), String> {
    // Clear ambient capabilities.
    unsafe { libc::prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0) };
    // Clear capability bounding set inside user namespace.
    for cap in 0..=63 {
        let res = unsafe { libc::prctl(PR_CAPBSET_DROP, cap, 0, 0, 0) };
        if res != 0 {
            let err = io::Error::last_os_error().raw_os_error();
            if err != Some(libc::EINVAL) && err != Some(libc::EPERM) {
                return Err(errno_err(&format!("PR_CAPBSET_DROP({cap})")));
            }
        }
    }
    // Clear effective/permitted/inheritable capability sets.
    let header = CapabilityHeader {
        version: LINUX_CAPABILITY_VERSION_3,
        pid: 0,
    };
    let data = [CapabilityData::default(); 2];
    if unsafe {
        libc::syscall(
            libc::SYS_capset,
            &header as *const CapabilityHeader,
            data.as_ptr(),
        )
    } != 0
    {
        return Err(errno_err("capset"));
    }
    if unsafe { libc::prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
        return Err(errno_err("prctl(PR_SET_NO_NEW_PRIVS)"));
    }
    Ok(())
}

struct OpenedHostFds {
    rootfs: OwnedFd,
    nested_bwrap_exe: Option<OwnedFd>,
    workspace: OwnedFd,
    scratch: OwnedFd,
    caches: Vec<(String, OwnedFd)>,
    result_cache_credentials: Option<OwnedFd>,
    batch_attribution: Option<OwnedFd>,
    resolv_conf: Option<OwnedFd>,
    hosts: Option<OwnedFd>,
}

fn open_host_fds(config: &Config) -> Result<OpenedHostFds, String> {
    let rootfs = open_path_fd(&config.rootfs, false)?;
    let nested_bwrap_exe = if config.enable_bwrap {
        Some(open_path_fd(
            &config.nested_bwrap_dir.join("usr/bin/bwrap"),
            false,
        )?)
    } else {
        None
    };
    let workspace = open_path_fd(&config.workspace, false)?;
    let scratch = open_path_fd(&config.scratch, false)?;
    let mut caches = Vec::with_capacity(config.caches.len());
    for (name, path) in &config.caches {
        caches.push((name.clone(), open_path_fd(path, false)?));
    }
    let result_cache_credentials = config
        .result_cache_credentials
        .as_deref()
        .map(|path| open_regular_file_fd(path, "result-cache credentials"))
        .transpose()?;
    let batch_attribution = config
        .batch_attribution_file
        .as_deref()
        .map(|path| open_regular_file_fd(path, "batch attribution file"))
        .transpose()?;
    let open_opt_host_file = |p: &str| -> Option<OwnedFd> {
        let path = Path::new(p);
        if !path.is_file() {
            return None;
        }
        let c = path_cstr(path).ok()?;
        let fd = unsafe { libc::open(c.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
        if fd >= 0 {
            Some(unsafe { OwnedFd::from_raw_fd(fd) })
        } else {
            None
        }
    };
    Ok(OpenedHostFds {
        rootfs,
        nested_bwrap_exe,
        workspace,
        scratch,
        caches,
        result_cache_credentials,
        batch_attribution,
        resolv_conf: open_opt_host_file("/etc/resolv.conf"),
        hosts: open_opt_host_file("/etc/hosts"),
    })
}

fn verify_host_fds_same(parent: &OpenedHostFds, child: &OpenedHostFds) -> Result<(), String> {
    verify_same_inode(
        parent.rootfs.as_raw_fd(),
        child.rootfs.as_raw_fd(),
        "rootfs",
    )?;
    match (&parent.nested_bwrap_exe, &child.nested_bwrap_exe) {
        (Some(p), Some(c)) => verify_same_inode(p.as_raw_fd(), c.as_raw_fd(), "nested-bwrap")?,
        (None, None) => {}
        _ => return Err("nested-bwrap state changed during namespace setup".to_owned()),
    }
    verify_same_inode(
        parent.workspace.as_raw_fd(),
        child.workspace.as_raw_fd(),
        "workspace",
    )?;
    verify_same_inode(
        parent.scratch.as_raw_fd(),
        child.scratch.as_raw_fd(),
        "scratch",
    )?;
    if parent.caches.len() != child.caches.len() {
        return Err("cache mount set changed during namespace setup".to_owned());
    }
    for ((p_name, p_fd), (c_name, c_fd)) in parent.caches.iter().zip(child.caches.iter()) {
        if p_name != c_name {
            return Err("cache mount order changed during namespace setup".to_owned());
        }
        verify_same_inode(
            p_fd.as_raw_fd(),
            c_fd.as_raw_fd(),
            &format!("cache:{p_name}"),
        )?;
    }
    for (label, p_opt, c_opt) in [
        (
            "result-cache credentials",
            &parent.result_cache_credentials,
            &child.result_cache_credentials,
        ),
        (
            "batch attribution file",
            &parent.batch_attribution,
            &child.batch_attribution,
        ),
        ("resolv.conf", &parent.resolv_conf, &child.resolv_conf),
        ("hosts", &parent.hosts, &child.hosts),
    ] {
        match (p_opt, c_opt) {
            (Some(p), Some(c)) => verify_same_inode(p.as_raw_fd(), c.as_raw_fd(), label)?,
            (None, None) => {}
            _ => return Err(format!("{label} changed during namespace setup")),
        }
    }
    Ok(())
}

fn setup_and_exec_child(
    config: &Config,
    parent_fds: OpenedHostFds,
    real_uid: libc::uid_t,
    real_gid: libc::gid_t,
    parent_pid: libc::pid_t,
    setup_pipe_w: RawFd,
) -> ! {
    let fail = |msg: String| -> ! {
        eprintln!("agcoord-image: {msg}");
        unsafe { libc::_exit(125) };
    };

    if config.die_with_parent {
        if unsafe { libc::prctl(PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) } != 0 {
            fail(errno_err("prctl(PR_SET_PDEATHSIG)"));
        }
        if unsafe { libc::getppid() } != parent_pid {
            unsafe { libc::_exit(125) };
        }
    }

    if let Err(err) = fs::write("/proc/self/setgroups", b"deny\n") {
        fail(format!("writing /proc/self/setgroups failed: {err}"));
    }
    if let Err(err) = fs::write(
        "/proc/self/uid_map",
        format!("{} {real_uid} 1\n", config.uid),
    ) {
        fail(format!("writing /proc/self/uid_map failed: {err}"));
    }
    if let Err(err) = fs::write(
        "/proc/self/gid_map",
        format!("{} {real_gid} 1\n", config.gid),
    ) {
        fail(format!("writing /proc/self/gid_map failed: {err}"));
    }

    let idmap_supervisor =
        if config.enable_bwrap && !config.probe_only && (config.uid == 0 || config.gid == 0) {
            let aa_enforced = apparmor_enforcement_active().unwrap_or_else(|e| fail(e));
            let userns_fd = unsafe {
                libc::open(
                    c"/proc/self/ns/user".as_ptr(),
                    libc::O_RDONLY | libc::O_CLOEXEC,
                )
            };
            if userns_fd < 0 {
                fail(errno_err("open(/proc/self/ns/user)"));
            }
            let userns_owned = unsafe { OwnedFd::from_raw_fd(userns_fd) };
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            if unsafe { libc::fstat(userns_owned.as_raw_fd(), &mut st) } != 0 {
                fail(errno_err("fstat(/proc/self/ns/user)"));
            }
            let sock_name =
                generate_idmap_socket_name(unsafe { libc::getpid() }).unwrap_or_else(|e| fail(e));
            let listener = bind_abstract_idmap_listener(&sock_name).unwrap_or_else(|e| fail(e));
            Some((sock_name, listener, (st.st_dev, st.st_ino), aa_enforced))
        } else {
            None
        };

    let old_umask = unsafe { libc::umask(0) };

    // Isolate mount propagation before creating any mounts.
    if let Err(err) = mount_raw(
        None,
        &CStrPath::from_str("/").unwrap(),
        None,
        libc::MS_SILENT | libc::MS_SLAVE | libc::MS_REC,
        None,
    ) {
        fail(format!("make / slave failed: {err}"));
    }

    // Re-open all validated host paths inside the child's own mount namespace so every descriptor
    // satisfies Linux `check_mnt()` during `overlayfs` and `MS_BIND`, while pinning the exact
    // inodes opened before `clone`.
    let host_fds = match open_host_fds(config) {
        Ok(fds) => fds,
        Err(e) => fail(format!("reopen host paths: {e}")),
    };
    if let Err(e) = verify_host_fds_same(&parent_fds, &host_fds) {
        fail(e);
    }
    drop(parent_fds);

    // Mount tmpfs in the job's memory cgroup v2 at /tmp (private to this mount ns).
    // upperdir and workdir stay outside newroot after the second pivot_root.
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_str("tmpfs").unwrap()),
        &CStrPath::from_str("/tmp").unwrap(),
        Some(&CStrPath::from_str("tmpfs").unwrap()),
        libc::MS_NODEV | libc::MS_NOSUID,
        None,
    ) {
        fail(format!("mount tmpfs on /tmp failed: {err}"));
    }

    if let Err(err) = env::set_current_dir("/tmp") {
        fail(format!("chdir /tmp failed: {err}"));
    }
    for d in [
        "newroot",
        "oldroot",
        "tmp-overlay-upper",
        "tmp-overlay-work",
    ] {
        if let Err(err) = fs::create_dir(d) {
            fail(format!("mkdir /tmp/{d} failed: {err}"));
        }
    }
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_str("newroot").unwrap()),
        &CStrPath::from_str("newroot").unwrap(),
        None,
        libc::MS_SILENT | libc::MS_BIND | libc::MS_REC,
        None,
    ) {
        fail(format!("bind newroot failed: {err}"));
    }
    if unsafe { libc::syscall(libc::SYS_pivot_root, c"/tmp".as_ptr(), c"oldroot".as_ptr()) } != 0 {
        fail(errno_err("pivot_root(/tmp, oldroot)"));
    }
    if let Err(err) = env::set_current_dir("/") {
        fail(format!("chdir / after first pivot_root failed: {err}"));
    }

    if let Err(err) = fs::create_dir("proc") {
        fail(format!("mkdir /proc failed: {err}"));
    }
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_str("oldroot/proc").unwrap()),
        &CStrPath::from_str("proc").unwrap(),
        None,
        libc::MS_SILENT | libc::MS_BIND | libc::MS_REC,
        None,
    ) {
        fail(format!("mount proc during setup failed: {err}"));
    }

    // Mount overlayfs rootfs from caller-owned unpacked rootfs so copy-up never sees unmapped
    // host 0:0 lowerdir directories (which fails with EOVERFLOW in unprivileged userns).
    let lowerdir = format!("/proc/self/fd/{}", host_fds.rootfs.as_raw_fd());
    let overlay_opts = format!(
        "lowerdir={lowerdir},upperdir=/tmp-overlay-upper,workdir=/tmp-overlay-work,userxattr"
    );
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_str("overlay").unwrap()),
        &CStrPath::from_str("/newroot").unwrap(),
        Some(&CStrPath::from_str("overlay").unwrap()),
        libc::MS_NOSUID | libc::MS_NODEV,
        Some(&CStrPath::from_str(&overlay_opts).unwrap_or_else(|e| fail(e))),
    ) {
        fail(format!("mount overlayfs failed ({overlay_opts}): {err}"));
    }

    let newroot_fd = match open_path_fd(Path::new("/newroot"), false) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };

    // Mount minimal /dev on /newroot/dev.
    let dev_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "dev", true) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_str("tmpfs").unwrap()),
        &CStrPath::from_fd(dev_fd.as_raw_fd()),
        Some(&CStrPath::from_str("tmpfs").unwrap()),
        libc::MS_NOSUID | libc::MS_NOEXEC,
        Some(&CStrPath::from_str("mode=0755").unwrap()),
    ) {
        fail(format!("mount /dev tmpfs failed: {err}"));
    }
    let dev_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "dev", false) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    for node in ["null", "zero", "full", "random", "urandom", "tty"] {
        let src = PathBuf::from("/oldroot/dev").join(node);
        let src_fd = match open_path_fd(&src, true) {
            Ok(fd) => fd,
            Err(e) => fail(e),
        };
        let dst = match ensure_file_node_confined(dev_fd.as_raw_fd(), node) {
            Ok(fd) => fd,
            Err(e) => fail(e),
        };
        if let Err(err) = mount_raw(
            Some(&CStrPath::from_fd(src_fd.as_raw_fd())),
            &CStrPath::from_fd(dst.as_raw_fd()),
            None,
            libc::MS_SILENT | libc::MS_BIND | libc::MS_NOSUID | libc::MS_NOEXEC,
            None,
        ) {
            fail(format!("bind /dev/{node} failed: {err}"));
        }
    }
    for (link_name, target) in [
        ("stdin", "/proc/self/fd/0"),
        ("stdout", "/proc/self/fd/1"),
        ("stderr", "/proc/self/fd/2"),
        ("fd", "/proc/self/fd"),
        ("core", "/proc/kcore"),
        ("ptmx", "pts/ptmx"),
    ] {
        let link_path = Path::new("/newroot/dev").join(link_name);
        if let Err(err) = symlink(target, &link_path) {
            fail(format!("symlink /dev/{link_name} failed: {err}"));
        }
    }
    if let Err(err) = fs::create_dir(Path::new("/newroot/dev/shm")) {
        fail(format!("mkdir /dev/shm failed: {err}"));
    }
    // Mount an isolated devpts instance for container-scoped PTYs. Omit `gid=` because the
    // single-GID user namespace maps only `config.gid` (an unmapped `tty` gid would fail with
    // EINVAL), and omit `MS_NODEV` so `/dev/pts/ptmx` and allocated slave PTYs can be opened.
    let pts_fd = match openat_dir_or_create(dev_fd.as_raw_fd(), "pts", true) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_str("devpts").unwrap()),
        &CStrPath::from_fd(pts_fd.as_raw_fd()),
        Some(&CStrPath::from_str("devpts").unwrap()),
        libc::MS_NOSUID | libc::MS_NOEXEC,
        Some(&CStrPath::from_str("newinstance,ptmxmode=0666,mode=0620").unwrap()),
    ) {
        fail(format!("mount /dev/pts devpts failed: {err}"));
    }
    drop(pts_fd);
    if let Some((ref sock_name, _, _, _)) = idmap_supervisor {
        let fd = unsafe {
            libc::openat(
                dev_fd.as_raw_fd(),
                IDMAP_DEV_FILE_BYTES.as_ptr().cast(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                0o444,
            )
        };
        if fd < 0 {
            fail(errno_err("create /dev/.agcoord-bwrap-idmap"));
        }
        let payload = format!("{sock_name}\n");
        let write_res = write_all_fd(fd, payload.as_bytes());
        unsafe { libc::close(fd) };
        if let Err(err) = write_res {
            fail(format!("write /dev/.agcoord-bwrap-idmap failed: {err}"));
        }
    }

    // Mount host /proc inside /newroot/proc, remounting sensitive proc subtrees read-only.
    let new_proc_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "proc", true) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_str("oldroot/proc").unwrap()),
        &CStrPath::from_fd(new_proc_fd.as_raw_fd()),
        None,
        libc::MS_SILENT | libc::MS_BIND | libc::MS_REC,
        None,
    ) {
        fail(format!("bind /proc failed: {err}"));
    }
    let new_proc_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "proc", false) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    for sub in ["sys", "sysrq-trigger", "irq", "bus"] {
        let c_sub = cstr(sub).unwrap();
        if unsafe { libc::faccessat(new_proc_fd.as_raw_fd(), c_sub.as_ptr(), libc::W_OK, 0) } == 0
            && let Ok(sub_fd) = openat_dir_or_create(new_proc_fd.as_raw_fd(), sub, false)
        {
            let _ = mount_raw(
                Some(&CStrPath::from_fd(sub_fd.as_raw_fd())),
                &CStrPath::from_fd(sub_fd.as_raw_fd()),
                None,
                libc::MS_SILENT | libc::MS_BIND | libc::MS_REC,
                None,
            );
            if let Ok(re_fd) = openat_dir_or_create(new_proc_fd.as_raw_fd(), sub, false) {
                let _ = make_ro(
                    re_fd.as_raw_fd(),
                    &format!("/newroot/proc/{sub}"),
                    true,
                    false,
                );
            }
        }
    }

    // Mount read-only /sys.
    let new_sys_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "sys", true) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_str("oldroot/sys").unwrap()),
        &CStrPath::from_fd(new_sys_fd.as_raw_fd()),
        None,
        libc::MS_SILENT | libc::MS_BIND | libc::MS_REC,
        None,
    ) {
        fail(format!("bind /sys failed: {err}"));
    }
    let new_sys_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "sys", false) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(e) = make_ro(new_sys_fd.as_raw_fd(), "/newroot/sys", false, true) {
        fail(e);
    }

    // When read-only rootfs is enabled and $HOME is a non-excluded absolute normalized path,
    // mount a single-level copy-up overlayfs backed by the host unpacked rootfs (never stacking
    // overlayfs on /newroot overlayfs) or a fresh writable directory from the pivot tmpfs.
    if config.read_only_rootfs
        && let Some(home_rel) =
            classify_writable_home_rel(config.env.get("HOME").map(String::as_str))
    {
        match inspect_host_rootfs_dir(host_fds.rootfs.as_raw_fd(), &home_rel) {
            Ok(Some((host_home_fd, home_mode))) => {
                for d in ["/tmp-home-upper", "/tmp-home-work"] {
                    if let Err(err) = fs::create_dir(d) {
                        fail(format!("mkdir {d} failed: {err}"));
                    }
                }
                if let Err(err) =
                    fs::set_permissions("/tmp-home-upper", fs::Permissions::from_mode(home_mode))
                {
                    fail(format!("chmod /tmp-home-upper failed: {err}"));
                }
                let dst_home_fd =
                    match openat_dir_or_create(newroot_fd.as_raw_fd(), &home_rel, false) {
                        Ok(fd) => fd,
                        Err(e) => fail(format!("open HOME /{home_rel} failed: {e}")),
                    };
                let home_lower = format!("/proc/self/fd/{}", host_home_fd.as_raw_fd());
                let home_overlay_opts = format!(
                    "lowerdir={home_lower},upperdir=/tmp-home-upper,workdir=/tmp-home-work,userxattr"
                );
                if let Err(err) = mount_raw(
                    Some(&CStrPath::from_str("overlay").unwrap()),
                    &CStrPath::from_fd(dst_home_fd.as_raw_fd()),
                    Some(&CStrPath::from_str("overlay").unwrap()),
                    libc::MS_NOSUID | libc::MS_NODEV,
                    Some(&CStrPath::from_str(&home_overlay_opts).unwrap_or_else(|e| fail(e))),
                ) {
                    fail(format!(
                        "mount HOME overlayfs at /{home_rel} failed ({home_overlay_opts}): {err}"
                    ));
                }
            }
            Ok(None) => {
                if let Err(err) = fs::create_dir("/tmp-home") {
                    fail(format!("mkdir /tmp-home failed: {err}"));
                }
                if let Err(err) =
                    fs::set_permissions("/tmp-home", fs::Permissions::from_mode(0o755))
                {
                    fail(format!("chmod /tmp-home failed: {err}"));
                }
                let tmp_home_fd = match open_path_fd(Path::new("/tmp-home"), false) {
                    Ok(fd) => fd,
                    Err(e) => fail(e),
                };
                let dst_home_fd =
                    match openat_dir_or_create(newroot_fd.as_raw_fd(), &home_rel, true) {
                        Ok(fd) => fd,
                        Err(e) => fail(format!("prepare HOME /{home_rel} failed: {e}")),
                    };
                if let Err(err) = mount_raw(
                    Some(&CStrPath::from_fd(tmp_home_fd.as_raw_fd())),
                    &CStrPath::from_fd(dst_home_fd.as_raw_fd()),
                    None,
                    libc::MS_SILENT | libc::MS_BIND,
                    None,
                ) {
                    fail(format!("bind HOME /{home_rel} failed: {err}"));
                }
                let verify_home_fd =
                    match openat_dir_or_create(newroot_fd.as_raw_fd(), &home_rel, false) {
                        Ok(fd) => fd,
                        Err(e) => fail(e),
                    };
                if let Err(e) = verify_same_inode(
                    tmp_home_fd.as_raw_fd(),
                    verify_home_fd.as_raw_fd(),
                    &format!("/{home_rel}"),
                ) {
                    fail(e);
                }
            }
            Err(e) => fail(e),
        }
    }

    // Bind /etc/resolv.conf and /etc/hosts read-only if available on host.
    for (rel, opt_fd) in [
        ("etc/resolv.conf", &host_fds.resolv_conf),
        ("etc/hosts", &host_fds.hosts),
    ] {
        if let Some(src_fd) = opt_fd {
            let dst_fd = match ensure_file_node_confined(newroot_fd.as_raw_fd(), rel) {
                Ok(fd) => fd,
                Err(e) => fail(e),
            };
            if let Err(err) = mount_raw(
                Some(&CStrPath::from_fd(src_fd.as_raw_fd())),
                &CStrPath::from_fd(dst_fd.as_raw_fd()),
                None,
                libc::MS_SILENT | libc::MS_BIND,
                None,
            ) {
                fail(format!("bind /{rel} failed: {err}"));
            }
            let ro_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), rel, false) {
                Ok(fd) => fd,
                Err(e) => fail(e),
            };
            if let Err(e) = make_ro(ro_fd.as_raw_fd(), &format!("/newroot/{rel}"), true, false) {
                fail(e);
            }
        }
    }

    // Bind scratch to /tmp.
    let new_tmp_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "tmp", true) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_fd(host_fds.scratch.as_raw_fd())),
        &CStrPath::from_fd(new_tmp_fd.as_raw_fd()),
        None,
        libc::MS_SILENT | libc::MS_BIND,
        None,
    ) {
        fail(format!("bind /tmp failed: {err}"));
    }
    let verify_tmp_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "tmp", false) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(e) = verify_same_inode(
        host_fds.scratch.as_raw_fd(),
        verify_tmp_fd.as_raw_fd(),
        "/tmp",
    ) {
        fail(e);
    }

    if config.read_only_rootfs {
        if let Err(err) = fs::create_dir("/tmp-vartmp") {
            fail(format!("mkdir /tmp-vartmp failed: {err}"));
        }
        if let Err(err) = fs::set_permissions("/tmp-vartmp", fs::Permissions::from_mode(0o1777)) {
            fail(format!("chmod /tmp-vartmp failed: {err}"));
        }
        let vartmp_src_fd = match open_path_fd(Path::new("/tmp-vartmp"), false) {
            Ok(fd) => fd,
            Err(e) => fail(e),
        };
        let new_vartmp_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "var/tmp", true) {
            Ok(fd) => fd,
            Err(e) => fail(format!("prepare /var/tmp failed: {e}")),
        };
        if let Err(err) = mount_raw(
            Some(&CStrPath::from_fd(vartmp_src_fd.as_raw_fd())),
            &CStrPath::from_fd(new_vartmp_fd.as_raw_fd()),
            None,
            libc::MS_SILENT | libc::MS_BIND,
            None,
        ) {
            fail(format!("bind /var/tmp failed: {err}"));
        }
        let verify_vartmp_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "var/tmp", false)
        {
            Ok(fd) => fd,
            Err(e) => fail(e),
        };
        if let Err(e) = verify_same_inode(
            vartmp_src_fd.as_raw_fd(),
            verify_vartmp_fd.as_raw_fd(),
            "/var/tmp",
        ) {
            fail(e);
        }
    }

    // Bind workspace to /workspace and mask .git plus any declared internal subtrees (e.g. state dir).
    let new_ws_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "workspace", true) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_fd(host_fds.workspace.as_raw_fd())),
        &CStrPath::from_fd(new_ws_fd.as_raw_fd()),
        None,
        libc::MS_SILENT | libc::MS_BIND,
        None,
    ) {
        fail(format!("bind /workspace failed: {err}"));
    }
    let new_ws_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "workspace", false) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(e) = verify_same_inode(
        host_fds.workspace.as_raw_fd(),
        new_ws_fd.as_raw_fd(),
        WORKSPACE_MOUNT,
    ) {
        fail(e);
    }

    let mut git_st: libc::stat = unsafe { std::mem::zeroed() };
    let git_exists = unsafe {
        libc::fstatat(
            host_fds.workspace.as_raw_fd(),
            c".git".as_ptr(),
            &mut git_st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } == 0;
    if git_exists {
        if (git_st.st_mode & libc::S_IFMT) == libc::S_IFDIR {
            let mask_fd = match openat_dir_or_create(new_ws_fd.as_raw_fd(), ".git", false) {
                Ok(fd) => fd,
                Err(e) => fail(e),
            };
            if let Err(err) = mount_raw(
                Some(&CStrPath::from_str("tmpfs").unwrap()),
                &CStrPath::from_fd(mask_fd.as_raw_fd()),
                Some(&CStrPath::from_str("tmpfs").unwrap()),
                libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
                None,
            ) {
                fail(format!("mask /workspace/.git dir failed: {err}"));
            }
            let mask_ro_fd = match openat_dir_or_create(new_ws_fd.as_raw_fd(), ".git", false) {
                Ok(fd) => fd,
                Err(e) => fail(e),
            };
            if let Err(e) = make_ro(
                mask_ro_fd.as_raw_fd(),
                "/newroot/workspace/.git",
                true,
                false,
            ) {
                fail(e);
            }
        } else {
            let devnull = match open_path_fd(Path::new("/oldroot/dev/null"), true) {
                Ok(fd) => fd,
                Err(e) => fail(e),
            };
            let mask_fd = match openat_dir_or_create(new_ws_fd.as_raw_fd(), ".git", false) {
                Ok(fd) => fd,
                Err(e) => fail(e),
            };
            if let Err(err) = mount_raw(
                Some(&CStrPath::from_fd(devnull.as_raw_fd())),
                &CStrPath::from_fd(mask_fd.as_raw_fd()),
                None,
                libc::MS_SILENT | libc::MS_BIND,
                None,
            ) {
                fail(format!("mask /workspace/.git file failed: {err}"));
            }
            let mask_ro_fd = match openat_dir_or_create(new_ws_fd.as_raw_fd(), ".git", false) {
                Ok(fd) => fd,
                Err(e) => fail(e),
            };
            if let Err(e) = make_ro(
                mask_ro_fd.as_raw_fd(),
                "/newroot/workspace/.git",
                true,
                false,
            ) {
                fail(e);
            }
        }
    }

    for mask_rel in &config.masks {
        let mask_fd = match openat_dir_or_create(new_ws_fd.as_raw_fd(), mask_rel, true) {
            Ok(fd) => fd,
            Err(e) => fail(e),
        };
        if let Err(err) = mount_raw(
            Some(&CStrPath::from_str("tmpfs").unwrap()),
            &CStrPath::from_fd(mask_fd.as_raw_fd()),
            Some(&CStrPath::from_str("tmpfs").unwrap()),
            libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
            None,
        ) {
            fail(format!("mask /workspace/{mask_rel} failed: {err}"));
        }
        let mask_ro_fd = match openat_dir_or_create(new_ws_fd.as_raw_fd(), mask_rel, false) {
            Ok(fd) => fd,
            Err(e) => fail(e),
        };
        if let Err(e) = make_ro(
            mask_ro_fd.as_raw_fd(),
            &format!("/newroot/workspace/{mask_rel}"),
            true,
            false,
        ) {
            fail(e);
        }
    }

    // Mount /cache tmpfs + declared cache binds, then remount /cache read-only.
    if !host_fds.caches.is_empty() {
        let new_cache_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "cache", false) {
            Ok(fd) => fd,
            Err(err) => fail(format!("image rootfs {CACHE_MOUNT} unavailable: {err}")),
        };
        if let Err(err) = mount_raw(
            Some(&CStrPath::from_str("tmpfs").unwrap()),
            &CStrPath::from_fd(new_cache_fd.as_raw_fd()),
            Some(&CStrPath::from_str("tmpfs").unwrap()),
            libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
            Some(&CStrPath::from_str("mode=0755").unwrap()),
        ) {
            fail(format!("mount /cache tmpfs failed: {err}"));
        }
        let new_cache_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "cache", false) {
            Ok(fd) => fd,
            Err(e) => fail(e),
        };
        for (name, cache_fd) in &host_fds.caches {
            let slot_fd = match openat_dir_or_create(new_cache_fd.as_raw_fd(), name, true) {
                Ok(fd) => fd,
                Err(e) => fail(e),
            };
            if let Err(err) = mount_raw(
                Some(&CStrPath::from_fd(cache_fd.as_raw_fd())),
                &CStrPath::from_fd(slot_fd.as_raw_fd()),
                None,
                libc::MS_SILENT | libc::MS_BIND,
                None,
            ) {
                fail(format!("bind /cache/{name} failed: {err}"));
            }
            let verify_slot_fd = match openat_dir_or_create(new_cache_fd.as_raw_fd(), name, false) {
                Ok(fd) => fd,
                Err(e) => fail(e),
            };
            if let Err(e) =
                verify_same_inode(cache_fd.as_raw_fd(), verify_slot_fd.as_raw_fd(), name)
            {
                fail(e);
            }
        }
        if let Err(e) = make_ro(new_cache_fd.as_raw_fd(), "/newroot/cache", true, false) {
            fail(e);
        }
    }

    // Everything AGCoord provides sits in one tmpfs that shadows whatever the image keeps at
    // that path and is remounted read-only, so the job can neither unlink, replace, nor add to
    // what it holds. The credential file itself is read-only as well, while a gate may write its
    // attribution file. All of this happens before the final pivot_root, so it does not depend
    // on a writable root.
    let mut runtime_files: Vec<(&str, &OwnedFd, bool)> = Vec::new();
    if let Some(attribution) = &host_fds.batch_attribution {
        runtime_files.push((BATCH_ATTRIBUTION_NAME, attribution, false));
    }
    if let Some(credentials) = &host_fds.result_cache_credentials {
        runtime_files.push((RESULT_CACHE_CREDENTIALS_NAME, credentials, true));
    }
    if !runtime_files.is_empty()
        && let Err(e) = mount_runtime_files(newroot_fd.as_raw_fd(), &runtime_files)
    {
        fail(e);
    }

    // Opt-in nested bwrap VFS immutability: bind-mount host static bwrap over /usr/bin/bwrap
    // after locking /usr (mountpoint -> EBUSY) and /usr/bin (MS_BIND | MS_RDONLY -> EROFS/EBUSY)
    // while leaving /usr/local writable.
    if config.enable_bwrap {
        let bwrap_src_fd = host_fds
            .nested_bwrap_exe
            .as_ref()
            .unwrap_or_else(|| fail("nested bwrap executable fd missing".to_owned()));
        let new_usr_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "usr", true) {
            Ok(fd) => fd,
            Err(e) => fail(format!("missing /usr inside overlay: {e}")),
        };
        if let Err(err) = mount_raw(
            Some(&CStrPath::from_fd(new_usr_fd.as_raw_fd())),
            &CStrPath::from_fd(new_usr_fd.as_raw_fd()),
            None,
            libc::MS_SILENT | libc::MS_BIND,
            None,
        ) {
            fail(format!("bind /usr mountpoint failed: {err}"));
        }
        let new_usr_fd = match openat_dir_or_create(newroot_fd.as_raw_fd(), "usr", false) {
            Ok(fd) => fd,
            Err(e) => fail(format!("reopen /usr inside overlay: {e}")),
        };
        let new_usr_bin_fd = match openat_dir_or_create(new_usr_fd.as_raw_fd(), "bin", true) {
            Ok(fd) => fd,
            Err(e) => fail(format!("missing /usr/bin inside overlay: {e}")),
        };
        if let Err(err) = mount_raw(
            Some(&CStrPath::from_fd(new_usr_bin_fd.as_raw_fd())),
            &CStrPath::from_fd(new_usr_bin_fd.as_raw_fd()),
            None,
            libc::MS_SILENT | libc::MS_BIND,
            None,
        ) {
            fail(format!("bind /usr/bin failed: {err}"));
        }
        let new_usr_bin_fd = match openat_dir_or_create(new_usr_fd.as_raw_fd(), "bin", false) {
            Ok(fd) => fd,
            Err(e) => fail(format!("reopen /usr/bin inside overlay: {e}")),
        };
        let dst_bwrap_fd = match ensure_regular_file_at(new_usr_bin_fd.as_raw_fd(), "bwrap") {
            Ok(fd) => fd,
            Err(e) => fail(format!("prepare /usr/bin/bwrap failed: {e}")),
        };
        if let Err(err) = mount_raw(
            Some(&CStrPath::from_fd(bwrap_src_fd.as_raw_fd())),
            &CStrPath::from_fd(dst_bwrap_fd.as_raw_fd()),
            None,
            libc::MS_SILENT | libc::MS_BIND,
            None,
        ) {
            fail(format!("bind /usr/bin/bwrap failed: {err}"));
        }
        let ro_bwrap_fd = match openat_dir_or_create(new_usr_bin_fd.as_raw_fd(), "bwrap", false) {
            Ok(fd) => fd,
            Err(e) => fail(format!("reopen /usr/bin/bwrap failed: {e}")),
        };
        if let Err(e) = verify_same_inode(
            bwrap_src_fd.as_raw_fd(),
            ro_bwrap_fd.as_raw_fd(),
            "/usr/bin/bwrap",
        ) {
            fail(e);
        }
        if let Err(e) = make_ro(
            ro_bwrap_fd.as_raw_fd(),
            "/newroot/usr/bin/bwrap",
            false,
            false,
        ) {
            fail(e);
        }
        if let Err(e) = make_ro(new_usr_bin_fd.as_raw_fd(), "/newroot/usr/bin", false, false) {
            fail(e);
        }
        if config.read_only_rootfs
            && let Err(e) = make_ro(new_usr_fd.as_raw_fd(), "/newroot/usr", false, false)
        {
            fail(e);
        }
        let mut bw_st: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe {
            libc::fstatat(
                new_usr_bin_fd.as_raw_fd(),
                c"bwrap".as_ptr(),
                &mut bw_st,
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
            || (bw_st.st_mode & libc::S_IFMT) != libc::S_IFREG
        {
            fail("/usr/bin/bwrap missing from mounted nested-bwrap overlay".to_owned());
        }
    }

    if config.read_only_rootfs
        && let Err(e) = make_ro(newroot_fd.as_raw_fd(), "/newroot", false, false)
    {
        fail(e);
    }

    drop(newroot_fd);
    drop(host_fds);

    // Detach oldroot cleanly before second pivot_root into /newroot.
    if let Err(err) = mount_raw(
        Some(&CStrPath::from_str("oldroot").unwrap()),
        &CStrPath::from_str("oldroot").unwrap(),
        None,
        libc::MS_SILENT | libc::MS_REC | libc::MS_PRIVATE,
        None,
    ) {
        fail(format!("make oldroot private failed: {err}"));
    }
    if unsafe { libc::umount2(c"oldroot".as_ptr(), libc::MNT_DETACH) } != 0 {
        fail(errno_err("umount2(oldroot)"));
    }

    let tmp_root_fd = match open_path_fd(Path::new("/"), false) {
        Ok(fd) => fd,
        Err(e) => fail(e),
    };
    if let Err(err) = env::set_current_dir("/newroot") {
        fail(format!("chdir /newroot failed: {err}"));
    }
    if unsafe { libc::syscall(libc::SYS_pivot_root, c".".as_ptr(), c".".as_ptr()) } != 0 {
        fail(errno_err("second pivot_root(., .)"));
    }
    if unsafe { libc::fchdir(tmp_root_fd.as_raw_fd()) } != 0 {
        fail(errno_err("fchdir to tmp oldroot"));
    }
    drop(tmp_root_fd);
    if unsafe { libc::umount2(c".".as_ptr(), libc::MNT_DETACH) } != 0 {
        fail(errno_err("umount2(.) after second pivot"));
    }
    if let Err(err) = env::set_current_dir("/") {
        fail(format!("chdir / after second pivot failed: {err}"));
    }

    unsafe { libc::umask(old_umask) };
    if let Err(err) = env::set_current_dir(&config.chdir) {
        fail(format!("Cannot chdir to {}: {err}", config.chdir));
    }

    if config.probe_only {
        if setup_pipe_w >= 0 {
            let _ = write_all_fd(setup_pipe_w, &[0]);
        }
        unsafe { libc::_exit(0) };
    }

    // For opted-in rootful bwrap containers, keep a confined supervisor inside the container's
    // user namespace (with its container caps, invisible to job processes) to write single-ID
    // uid/gid maps for direct nested bwrap children while the job process drops all caps.
    if let Some((_, listener, userns2_id, enforce_apparmor)) = idmap_supervisor {
        let supervisor_pid = unsafe { libc::getpid() };
        let job_pid = unsafe { libc::fork() };
        if job_pid < 0 {
            fail(errno_err("fork idmap job"));
        }
        if job_pid > 0 {
            if setup_pipe_w >= 0 {
                unsafe { libc::close(setup_pipe_w) };
            }
            serve_idmap_supervisor(job_pid, config, listener, userns2_id, enforce_apparmor);
        }
        if unsafe { libc::prctl(PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) } != 0 {
            fail(errno_err("prctl(PR_SET_PDEATHSIG)"));
        }
        if unsafe { libc::getppid() } != supervisor_pid {
            unsafe { libc::_exit(125) };
        }
        drop(listener);
    }

    if let Err(err) = drop_capabilities_and_nnp() {
        fail(err);
    }

    // Prepare sanitized argv and envp.
    let mut envp_strings = Vec::with_capacity(config.env.len() + 1);
    let mut has_pwd = false;
    for (k, v) in &config.env {
        if k == "PWD" {
            has_pwd = true;
        }
        envp_strings.push(cstr(&format!("{k}={v}")).unwrap_or_else(|e| fail(e)));
    }
    if !has_pwd {
        envp_strings.push(cstr(&format!("PWD={}", config.chdir)).unwrap_or_else(|e| fail(e)));
    }

    let c_args: Vec<CString> = config
        .command
        .iter()
        .map(|s| cstr(s).unwrap_or_else(|e| fail(e)))
        .collect();
    let mut argv_ptrs: Vec<*const libc::c_char> = c_args.iter().map(|s| s.as_ptr()).collect();
    argv_ptrs.push(std::ptr::null());
    let mut envp_ptrs: Vec<*const libc::c_char> = envp_strings.iter().map(|s| s.as_ptr()).collect();
    envp_ptrs.push(std::ptr::null());

    // Unblock signals in the sandboxed process.
    let mut empty_mask: libc::sigset_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::sigemptyset(&mut empty_mask);
        libc::sigprocmask(libc::SIG_SETMASK, &empty_mask, std::ptr::null_mut());
    }

    // Tell parent monitor setup succeeded right before execve closes O_CLOEXEC pipe.
    if setup_pipe_w >= 0 {
        let _ = write_all_fd(setup_pipe_w, &[0]);
    }

    // Perform PATH resolution if command[0] contains no '/'.
    let prog = &config.command[0];
    let exec_target = if prog.contains('/') {
        Some(c_args[0].clone())
    } else {
        let path_val = config
            .env
            .get("PATH")
            .map(String::as_str)
            .unwrap_or("/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin");
        let mut found = None;
        for dir in path_val.split(':') {
            let base = if dir.is_empty() { "." } else { dir };
            let candidate = Path::new(base).join(prog);
            if let Ok(c) = path_cstr(&candidate)
                && unsafe { libc::access(c.as_ptr(), libc::X_OK) } == 0
            {
                found = Some(c);
                break;
            }
        }
        found
    };

    if let Some(target_c) = exec_target {
        unsafe { libc::execve(target_c.as_ptr(), argv_ptrs.as_ptr(), envp_ptrs.as_ptr()) };
    }
    let exec_err = io::Error::last_os_error();
    if setup_pipe_w >= 0 {
        // Writing a second byte marks execve failure (2 bytes -> do not report entered exit code).
        let _ = write_all_fd(setup_pipe_w, &[0]);
    }
    eprintln!(
        "agcoord-image: exec {} failed: {exec_err}",
        config.command[0]
    );
    unsafe { libc::_exit(125) };
}

fn propagate_exit_status(status: libc::c_int) -> i32 {
    if libc::WIFEXITED(status) {
        libc::WEXITSTATUS(status)
    } else if libc::WIFSIGNALED(status) {
        128 + libc::WTERMSIG(status)
    } else {
        1
    }
}

fn generate_idmap_socket_name(parent_pid: libc::pid_t) -> Result<String, String> {
    let mut entropy = [0u8; 16];
    let mut file = File::open("/dev/urandom")
        .map_err(|err| format!("cannot open /dev/urandom for idmap socket: {err}"))?;
    file.read_exact(&mut entropy)
        .map_err(|err| format!("cannot read /dev/urandom for idmap socket: {err}"))?;
    let mut hex = String::with_capacity(32);
    for b in entropy {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(format!("agcoord-bwrap-idmap-{parent_pid}-{hex}"))
}

fn bind_abstract_idmap_listener(sock_name: &str) -> Result<OwnedFd, String> {
    let name_bytes = sock_name.as_bytes();
    if name_bytes.is_empty() || name_bytes.len() >= 107 {
        return Err("invalid idmap socket name length".to_owned());
    }
    let fd = unsafe {
        libc::socket(
            libc::AF_UNIX,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        )
    };
    if fd < 0 {
        return Err(errno_err("socket(AF_UNIX)"));
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };

    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    // Abstract Unix socket: leading NUL byte followed by name bytes.
    for (idx, &byte) in name_bytes.iter().enumerate() {
        addr.sun_path[1 + idx] = byte as libc::c_char;
    }
    let addr_len = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + 1 + name_bytes.len())
        as libc::socklen_t;

    if unsafe {
        libc::bind(
            owned.as_raw_fd(),
            (&addr as *const libc::sockaddr_un).cast(),
            addr_len,
        )
    } != 0
    {
        return Err(errno_err("bind(idmap abstract socket)"));
    }
    if unsafe { libc::listen(owned.as_raw_fd(), 16) } != 0 {
        return Err(errno_err("listen(idmap abstract socket)"));
    }
    Ok(owned)
}

#[cfg(test)]
fn send_fd_with_byte(sock: RawFd, fd_to_send: RawFd) -> Result<(), String> {
    #[repr(C)]
    union CmsgBuf {
        buf: [u8; unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize],
        _align: libc::cmsghdr,
    }
    let mut byte = [b'U'];
    let mut iov = libc::iovec {
        iov_base: byte.as_mut_ptr().cast(),
        iov_len: byte.len(),
    };
    let mut cmsg_u = CmsgBuf {
        buf: [0u8; unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize],
    };
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = unsafe { cmsg_u.buf.as_mut_ptr().cast() };
    msg.msg_controllen = std::mem::size_of::<CmsgBuf>() as _;
    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(&msg);
        (*cmsg).cmsg_level = libc::SOL_SOCKET;
        (*cmsg).cmsg_type = libc::SCM_RIGHTS;
        (*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) as _;
        std::ptr::copy_nonoverlapping(&fd_to_send as *const RawFd, libc::CMSG_DATA(cmsg).cast(), 1);
    }
    loop {
        let n = unsafe { libc::sendmsg(sock, &msg, libc::MSG_NOSIGNAL) };
        if n > 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(format!("sendmsg: {err}"));
        }
    }
}

fn recv_message_with_fd(
    sock: RawFd,
    max_bytes: usize,
    stop_marker: Option<&[u8]>,
) -> Result<(Vec<u8>, Option<OwnedFd>), String> {
    #[repr(C)]
    union CmsgBuf {
        buf: [u8; unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32 * 4) } as usize],
        _align: libc::cmsghdr,
    }
    let mut data = Vec::new();
    let mut received_fd: Option<OwnedFd> = None;
    let mut extra_fd_error = false;
    let mut chunk = [0u8; 256];

    loop {
        let remaining = max_bytes.saturating_sub(data.len());
        if remaining == 0 {
            break;
        }
        let read_cap = remaining.min(chunk.len());
        let mut iov = libc::iovec {
            iov_base: chunk.as_mut_ptr().cast(),
            iov_len: read_cap,
        };
        let mut cmsg_u = CmsgBuf {
            buf: [0u8; unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32 * 4) }
                as usize],
        };
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = unsafe { cmsg_u.buf.as_mut_ptr().cast() };
        msg.msg_controllen = std::mem::size_of::<CmsgBuf>() as _;

        let n = unsafe { libc::recvmsg(sock, &mut msg, libc::MSG_CMSG_CLOEXEC) };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(format!("recvmsg: {err}"));
        }

        let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(&msg) };
        while !cmsg.is_null() {
            unsafe {
                if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                    let data_len = (*cmsg).cmsg_len as usize - libc::CMSG_LEN(0) as usize;
                    let fd_count = data_len / std::mem::size_of::<RawFd>();
                    let ptr = libc::CMSG_DATA(cmsg).cast::<RawFd>();
                    for i in 0..fd_count {
                        let fd = std::ptr::read_unaligned(ptr.add(i));
                        if received_fd.is_none() && !extra_fd_error {
                            received_fd = Some(OwnedFd::from_raw_fd(fd));
                        } else {
                            extra_fd_error = true;
                            libc::close(fd);
                        }
                    }
                }
                cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
            }
        }
        if extra_fd_error || (msg.msg_flags & libc::MSG_CTRUNC) != 0 {
            return Err("unexpected ancillary file descriptors in idmap message".to_owned());
        }
        if n == 0 {
            break;
        }
        data.extend_from_slice(&chunk[..n as usize]);
        match stop_marker {
            Some(marker) => {
                if data.ends_with(marker) {
                    break;
                }
            }
            None => break,
        }
    }
    Ok((data, received_fd))
}

fn verify_peer_apparmor_label(raw: &str) -> Result<(), String> {
    let trimmed = raw.trim_end_matches(['\0', '\n', '\r', ' ']);
    let whole = trimmed.strip_suffix(" (enforce)").unwrap_or(trimmed);
    let mut parts: Vec<&str> = whole
        .split("//&")
        .map(|part| part.strip_suffix(" (enforce)").unwrap_or(part))
        .collect();
    parts.sort_unstable();
    if parts == ["agcoord-admitted", "agcoord-bwrap"] {
        Ok(())
    } else {
        Err(format!(
            "refusing idmap peer with disallowed AppArmor label {trimmed:?}"
        ))
    }
}

fn apparmor_enforcement_active() -> Result<bool, String> {
    let enabled = match fs::read_to_string("/sys/module/apparmor/parameters/enabled") {
        Ok(content) => content.trim_start().starts_with(['Y', 'y']),
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(format!("read apparmor enabled state: {err}")),
    };
    if !enabled {
        return Ok(false);
    }
    let current = fs::read_to_string("/proc/self/attr/current")
        .map_err(|err| format!("read /proc/self/attr/current: {err}"))?;
    let trimmed = current.trim_end_matches(['\0', '\n', '\r', ' ']);
    Ok(trimmed != "unconfined")
}

fn verify_namespace_is_direct_child(
    ns_fd: RawFd,
    expected_parent: (libc::dev_t, libc::ino_t),
) -> Result<(), String> {
    let nstype = unsafe { libc::ioctl(ns_fd, NS_GET_NSTYPE) };
    if nstype < 0 {
        return Err(errno_err("ioctl(NS_GET_NSTYPE)"));
    }
    if nstype != libc::CLONE_NEWUSER {
        return Err(format!("unexpected namespace type {nstype:#x}"));
    }
    let parent_fd = unsafe { libc::ioctl(ns_fd, NS_GET_PARENT) };
    if parent_fd < 0 {
        return Err(errno_err("ioctl(NS_GET_PARENT)"));
    }
    let owned_parent = unsafe { OwnedFd::from_raw_fd(parent_fd) };
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(owned_parent.as_raw_fd(), &mut st) } != 0 {
        return Err(errno_err("fstat(parent_userns)"));
    }
    if (st.st_dev, st.st_ino) != expected_parent {
        return Err("userns is not a direct child of container userns".to_owned());
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct ParsedIdmapRequest {
    pid: u32,
    write_uid: bool,
    uid_map: String,
    deny_groups: bool,
    gid_map: String,
}

fn parse_single_id_mapping(
    line: &str,
    expected_lower_id: u32,
    label: &str,
) -> Result<String, String> {
    let parts: Vec<&str> = line.split(' ').collect();
    if parts.len() != 3 {
        return Err(format!("invalid {label} syntax: {line:?}"));
    }
    let inner_id: u32 = parts[0]
        .parse()
        .map_err(|_| format!("invalid {label} inner id: {:?}", parts[0]))?;
    let lower_id: u32 = parts[1]
        .parse()
        .map_err(|_| format!("invalid {label} lower id: {:?}", parts[1]))?;
    let count: u32 = parts[2]
        .parse()
        .map_err(|_| format!("invalid {label} count: {:?}", parts[2]))?;
    if count != 1 {
        return Err(format!("disallowed {label} count {count}"));
    }
    if lower_id != expected_lower_id {
        return Err(format!(
            "disallowed {label} lower id {lower_id} (expected {expected_lower_id})"
        ));
    }
    Ok(format!("{inner_id} {lower_id} 1\n"))
}

fn parse_and_validate_idmap_request(
    payload: &str,
    expected_uid: u32,
    expected_gid: u32,
) -> Result<ParsedIdmapRequest, String> {
    let mut lines = payload.lines();
    if lines.next() != Some("AGCOORD_IDMAP_V1") || !payload.ends_with("\nEND\n") {
        return Err("malformed idmap request framing".to_owned());
    }

    let mut pid: Option<u32> = None;
    let mut write_uid: Option<bool> = None;
    let mut uid_map: Option<String> = None;
    let mut deny_groups: Option<bool> = None;
    let mut gid_map: Option<String> = None;
    let mut saw_end = false;

    for line in lines {
        if line == "END" {
            saw_end = true;
            break;
        }
        let Some((key, val)) = line.split_once('=') else {
            return Err(format!("malformed idmap field: {line:?}"));
        };
        match key {
            "pid" if pid.is_none() => {
                let parsed: u32 = val
                    .parse()
                    .map_err(|_| format!("invalid pid value: {val:?}"))?;
                if parsed == 0 {
                    return Err("pid must be positive".to_owned());
                }
                pid = Some(parsed);
            }
            "write_uid" if write_uid.is_none() => {
                write_uid = Some(match val {
                    "0" => false,
                    "1" => true,
                    _ => return Err(format!("invalid write_uid value: {val:?}")),
                });
            }
            "uid_map" if uid_map.is_none() => {
                uid_map = Some(parse_single_id_mapping(val, expected_uid, "uid_map")?);
            }
            "deny_groups" if deny_groups.is_none() => {
                deny_groups = Some(match val {
                    "0" => false,
                    "1" => true,
                    _ => return Err(format!("invalid deny_groups value: {val:?}")),
                });
            }
            "gid_map" if gid_map.is_none() => {
                gid_map = Some(parse_single_id_mapping(val, expected_gid, "gid_map")?);
            }
            _ => return Err(format!("unexpected or duplicate idmap field: {key:?}")),
        }
    }

    if !saw_end {
        return Err("missing END marker in idmap request".to_owned());
    }
    let write_uid = write_uid.ok_or_else(|| "missing write_uid".to_owned())?;
    let deny_groups = deny_groups.ok_or_else(|| "missing deny_groups".to_owned())?;
    if write_uid && !deny_groups {
        return Err("write_uid requires deny_groups=1".to_owned());
    }
    Ok(ParsedIdmapRequest {
        pid: pid.ok_or_else(|| "missing pid".to_owned())?,
        write_uid,
        uid_map: uid_map.ok_or_else(|| "missing uid_map".to_owned())?,
        deny_groups,
        gid_map: gid_map.ok_or_else(|| "missing gid_map".to_owned())?,
    })
}

fn open_proc_dir(pid: u32) -> Result<OwnedFd, String> {
    let path = PathBuf::from(format!("/proc/{pid}"));
    let c_path = path_cstr(&path)?;
    let fd = unsafe {
        libc::open(
            c_path.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(format!(
            "cannot open /proc/{pid}: {}",
            io::Error::last_os_error()
        ));
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn read_proc_file_bounded_at(
    proc_fd: RawFd,
    name: &str,
    follow_symlink: bool,
) -> Result<String, io::Error> {
    let c_name = CString::new(name)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in proc filename"))?;
    let mut flags = libc::O_RDONLY | libc::O_CLOEXEC;
    if !follow_symlink {
        flags |= libc::O_NOFOLLOW;
    }
    let fd = unsafe { libc::openat(proc_fd, c_name.as_ptr(), flags) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let file = unsafe { File::from_raw_fd(fd) };
    let mut out = String::new();
    file.take(64 * 1024).read_to_string(&mut out)?;
    Ok(out)
}

fn parse_proc_status_ppid(status: &str) -> Result<u32, String> {
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("PPid:") {
            return rest
                .trim()
                .parse::<u32>()
                .map_err(|_| format!("invalid PPid in proc status: {rest:?}"));
        }
    }
    Err("missing PPid in proc status".to_owned())
}

fn verify_proc_status_matches_ids(
    status: &str,
    real_uid: u32,
    real_gid: u32,
) -> Result<(), String> {
    let parse_quad = |prefix: &str, expected: u32| -> Result<(), String> {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix(prefix) {
                let ids: Vec<u32> = rest
                    .split_whitespace()
                    .map(str::parse::<u32>)
                    .collect::<std::result::Result<_, _>>()
                    .map_err(|_| format!("invalid {prefix} line in proc status: {rest:?}"))?;
                if ids.len() != 4 || ids.iter().any(|&v| v != expected) {
                    return Err(format!("proc status {prefix} mismatch: {ids:?}"));
                }
                return Ok(());
            }
        }
        Err(format!("missing {prefix} in proc status"))
    };
    parse_quad("Uid:", real_uid)?;
    parse_quad("Gid:", real_gid)?;
    Ok(())
}

fn verify_proc_is_strict_descendant(
    proc_fd: RawFd,
    req_pid: u32,
    peer_pid: u32,
    real_uid: u32,
    real_gid: u32,
) -> Result<(), String> {
    if req_pid == peer_pid {
        return Err(format!(
            "idmap pid {req_pid} matches parent peer pid {peer_pid}; expected child userns pid"
        ));
    }
    let mut current_fd: Option<OwnedFd> = None;
    for depth in 0..3 {
        let fd = current_fd.as_ref().map_or(proc_fd, AsRawFd::as_raw_fd);
        let status = read_proc_file_bounded_at(fd, "status", false)
            .map_err(|err| format!("read proc status failed: {err}"))?;
        if depth == 0 {
            verify_proc_status_matches_ids(&status, real_uid, real_gid)?;
        }
        let ppid = parse_proc_status_ppid(&status)?;
        if ppid == peer_pid {
            return Ok(());
        }
        if ppid <= 1 {
            break;
        }
        current_fd = Some(open_proc_dir(ppid)?);
    }
    Err(format!(
        "idmap pid {req_pid} is not a child/descendant of peer pid {peer_pid}"
    ))
}

fn verify_proc_map_state_via_proc_fd(
    proc_fd: RawFd,
    write_uid: bool,
    real_uid: u32,
) -> Result<(), String> {
    let uid_map = read_proc_file_bounded_at(proc_fd, "uid_map", false)
        .map_err(|err| format!("read uid_map via proc_fd: {err}"))?;
    let gid_map = read_proc_file_bounded_at(proc_fd, "gid_map", false)
        .map_err(|err| format!("read gid_map via proc_fd: {err}"))?;
    if !gid_map.trim().is_empty() {
        return Err("proc gid_map is already initialized".to_owned());
    }
    if write_uid {
        if !uid_map.trim().is_empty() {
            return Err("proc uid_map is already initialized".to_owned());
        }
        return Ok(());
    }
    let lines: Vec<&str> = uid_map
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    if lines.len() != 1 {
        return Err("existing proc uid_map must contain a single mapping line".to_owned());
    }
    let normalized = lines[0].split_whitespace().collect::<Vec<_>>().join(" ");
    parse_single_id_mapping(&normalized, real_uid, "existing proc uid_map")?;
    Ok(())
}

fn verify_proc_userns_matches(
    proc_fd: RawFd,
    userns3_fd: RawFd,
    enforce_apparmor: bool,
) -> Result<(), String> {
    let fd = unsafe {
        libc::openat(
            proc_fd,
            c"ns/user".as_ptr(),
            libc::O_RDONLY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        let err = io::Error::last_os_error();
        // `agcoord-bwrap` enforces `deny ptrace (readby, tracedby)`, so Linux's proc_ns_get_link
        // `PTRACE_MODE_READ_FSCREDS` check returns EACCES under active AppArmor confinement even
        // though parent/child lineage, UID/GID, and unmapped uid_map/gid_map are already verified
        // via `proc_fd`.
        if enforce_apparmor && err.raw_os_error() == Some(libc::EACCES) {
            return Ok(());
        }
        return Err(format!("cannot open proc ns/user: {err}"));
    }
    let owned_ns = unsafe { OwnedFd::from_raw_fd(fd) };
    verify_same_inode(
        owned_ns.as_raw_fd(),
        userns3_fd,
        "idmap peer /proc/<pid>/ns/user",
    )
}

fn open_proc_write_at(proc_fd: RawFd, name: &str) -> io::Result<OwnedFd> {
    let c_name = CString::new(name)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in proc filename"))?;
    let fd = unsafe {
        libc::openat(
            proc_fd,
            c_name.as_ptr(),
            libc::O_WRONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn write_proc_file_at(proc_fd: RawFd, name: &str, data: &[u8]) -> Result<(), String> {
    let fd = open_proc_write_at(proc_fd, name).map_err(|err| format!("open {name}: {err}"))?;
    write_all_fd(fd.as_raw_fd(), data)
}

fn ensure_setgroups_denied_via_proc_fd(proc_fd: RawFd, write_deny: bool) -> Result<(), String> {
    if write_deny {
        match open_proc_write_at(proc_fd, "setgroups") {
            Ok(fd) => {
                write_all_fd(fd.as_raw_fd(), b"deny\n")
                    .map_err(|err| format!("write setgroups via proc_fd: {err}"))?;
                Ok(())
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(format!("open setgroups via proc_fd: {err}")),
        }
    } else {
        match read_proc_file_bounded_at(proc_fd, "setgroups", false) {
            Ok(content) if content.trim() == "deny" => Ok(()),
            Ok(content) => Err(format!(
                "gid_map requires setgroups=deny (found {:?})",
                content.trim()
            )),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(format!("read setgroups via proc_fd: {err}")),
        }
    }
}

fn process_idmap_request(
    conn: &OwnedFd,
    config: &Config,
    real_uid: u32,
    real_gid: u32,
    userns2_id: (libc::dev_t, libc::ino_t),
    enforce_apparmor: bool,
) -> Result<(), String> {
    let mut ucred: libc::ucred = unsafe { std::mem::zeroed() };
    let mut ucred_len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    if unsafe {
        libc::getsockopt(
            conn.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut ucred as *mut libc::ucred).cast(),
            &mut ucred_len,
        )
    } != 0
    {
        return Err(errno_err("getsockopt(SO_PEERCRED)"));
    }
    if ucred.uid != real_uid || ucred.gid != real_gid || ucred.pid <= 0 {
        return Err("idmap peer uid/gid/pid invalid".to_owned());
    }

    if enforce_apparmor {
        let mut peersec = [0u8; 256];
        let mut peersec_len = peersec.len() as libc::socklen_t;
        if unsafe {
            libc::getsockopt(
                conn.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERSEC,
                peersec.as_mut_ptr().cast(),
                &mut peersec_len,
            )
        } != 0
        {
            return Err(errno_err("getsockopt(SO_PEERSEC)"));
        }
        let used = (peersec_len as usize).min(peersec.len());
        let label = std::str::from_utf8(&peersec[..used])
            .map_err(|_| "non-utf8 SO_PEERSEC label".to_owned())?;
        verify_peer_apparmor_label(label)?;
    }

    let timeout = libc::timeval {
        tv_sec: 1,
        tv_usec: 0,
    };
    let _ = unsafe {
        libc::setsockopt(
            conn.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVTIMEO,
            (&timeout as *const libc::timeval).cast(),
            std::mem::size_of::<libc::timeval>() as libc::socklen_t,
        )
    };

    let (bytes, userns3_opt) =
        recv_message_with_fd(conn.as_raw_fd(), IDMAP_MAX_REQUEST_BYTES, Some(b"\nEND\n"))?;
    let userns3_fd = userns3_opt.ok_or_else(|| "missing userns fd in idmap request".to_owned())?;
    verify_namespace_is_direct_child(userns3_fd.as_raw_fd(), userns2_id)?;

    let text = std::str::from_utf8(&bytes).map_err(|_| "non-utf8 idmap payload".to_owned())?;
    let req = parse_and_validate_idmap_request(text, config.uid, config.gid)?;

    let proc_fd = open_proc_dir(req.pid)?;
    verify_proc_is_strict_descendant(
        proc_fd.as_raw_fd(),
        req.pid,
        ucred.pid as u32,
        real_uid,
        real_gid,
    )?;
    verify_proc_map_state_via_proc_fd(proc_fd.as_raw_fd(), req.write_uid, real_uid)?;
    verify_proc_userns_matches(
        proc_fd.as_raw_fd(),
        userns3_fd.as_raw_fd(),
        enforce_apparmor,
    )?;

    if req.write_uid {
        write_proc_file_at(proc_fd.as_raw_fd(), "uid_map", req.uid_map.as_bytes())
            .map_err(|err| format!("write /proc/{}/uid_map: {err}", req.pid))?;
    }
    ensure_setgroups_denied_via_proc_fd(proc_fd.as_raw_fd(), req.deny_groups)?;
    write_proc_file_at(proc_fd.as_raw_fd(), "gid_map", req.gid_map.as_bytes())
        .map_err(|err| format!("write /proc/{}/gid_map: {err}", req.pid))?;

    Ok(())
}

const MAX_REJECTED_IDMAP_LOGS: u32 = 8;
const MAX_IDMAP_ACCEPTS_PER_POLL: usize = 4;

fn handle_idmap_connection(
    conn: OwnedFd,
    config: &Config,
    real_uid: u32,
    real_gid: u32,
    userns2_id: (libc::dev_t, libc::ino_t),
    enforce_apparmor: bool,
    rejected_logs: &mut u32,
) {
    let status = match process_idmap_request(
        &conn,
        config,
        real_uid,
        real_gid,
        userns2_id,
        enforce_apparmor,
    ) {
        Ok(()) => 0u8,
        Err(err) => {
            if *rejected_logs < MAX_REJECTED_IDMAP_LOGS {
                eprintln!("agcoord-image: idmap helper rejected request: {err}");
                *rejected_logs += 1;
                if *rejected_logs == MAX_REJECTED_IDMAP_LOGS {
                    eprintln!("agcoord-image: suppressing further idmap rejection logs");
                }
            }
            1u8
        }
    };
    let _ = write_all_fd(conn.as_raw_fd(), &[status]);
}

fn serve_idmap_supervisor(
    job_pid: libc::pid_t,
    config: &Config,
    listener: OwnedFd,
    userns2_id: (libc::dev_t, libc::ino_t),
    enforce_apparmor: bool,
) -> ! {
    // Prevent job processes from inspecting the supervisor via /proc/<pid>/.
    unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) };

    let mut mask: libc::sigset_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::sigemptyset(&mut mask);
        libc::sigaddset(&mut mask, libc::SIGCHLD);
        libc::sigaddset(&mut mask, libc::SIGTERM);
        libc::sigaddset(&mut mask, libc::SIGINT);
    }
    let signal_fd = unsafe { libc::signalfd(-1, &mask, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK) };
    if signal_fd < 0 {
        eprintln!(
            "agcoord-image: idmap supervisor signalfd failed: {}",
            io::Error::last_os_error()
        );
        unsafe { libc::kill(job_pid, libc::SIGKILL) };
        let _ = unsafe { libc::waitpid(job_pid, std::ptr::null_mut(), 0) };
        unsafe { libc::_exit(125) };
    }

    let mut exit_code: Option<i32> = None;
    let mut rejected_logs: u32 = 0;
    let mut pfds = [
        libc::pollfd {
            fd: signal_fd,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];

    let kill_and_reap_job = || {
        unsafe { libc::kill(job_pid, libc::SIGKILL) };
        let mut status: libc::c_int = 0;
        loop {
            let waited = unsafe { libc::waitpid(job_pid, &mut status, 0) };
            if waited >= 0 || io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                break;
            }
        }
    };

    while exit_code.is_none() {
        pfds[0].revents = 0;
        pfds[1].revents = 0;
        let pr = unsafe { libc::poll(pfds.as_mut_ptr(), pfds.len() as libc::nfds_t, -1) };
        if pr < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            eprintln!("agcoord-image: idmap supervisor poll failed: {err}");
            kill_and_reap_job();
            exit_code = Some(125);
            break;
        }
        if (pfds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
            eprintln!("agcoord-image: idmap supervisor signalfd closed unexpectedly");
            kill_and_reap_job();
            exit_code = Some(125);
            break;
        }

        // Prioritize SIGTERM/SIGINT/SIGCHLD handling ahead of queued socket traffic.
        let mut siginfo: libc::signalfd_siginfo = unsafe { std::mem::zeroed() };
        loop {
            let n = unsafe {
                libc::read(
                    signal_fd,
                    (&mut siginfo as *mut libc::signalfd_siginfo).cast(),
                    std::mem::size_of::<libc::signalfd_siginfo>(),
                )
            };
            if n <= 0 {
                break;
            }
            let signo = siginfo.ssi_signo as libc::c_int;
            if signo == libc::SIGTERM || signo == libc::SIGINT {
                unsafe { libc::kill(job_pid, signo) };
            }
        }

        let mut status: libc::c_int = 0;
        loop {
            let waited = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
            if waited == job_pid {
                exit_code = Some(propagate_exit_status(status));
                break;
            }
            if waited <= 0 {
                break;
            }
        }
        if exit_code.is_some() {
            break;
        }

        if (pfds[1].revents & libc::POLLIN) != 0 {
            for _ in 0..MAX_IDMAP_ACCEPTS_PER_POLL {
                let conn_fd = unsafe {
                    libc::accept4(
                        listener.as_raw_fd(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        libc::SOCK_CLOEXEC,
                    )
                };
                if conn_fd < 0 {
                    break;
                }
                let conn = unsafe { OwnedFd::from_raw_fd(conn_fd) };
                handle_idmap_connection(
                    conn,
                    config,
                    config.uid,
                    config.gid,
                    userns2_id,
                    enforce_apparmor,
                    &mut rejected_logs,
                );
            }
        }
    }

    unsafe {
        libc::close(signal_fd);
        libc::_exit(exit_code.unwrap_or(1));
    }
}

fn run_sandbox(config: &Config) -> Result<i32, String> {
    let real_uid = unsafe { libc::getuid() };
    let real_gid = unsafe { libc::getgid() };
    let host_fds = open_host_fds(config)?;

    let mut pipe_fds = [-1 as RawFd; 2];
    if unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return Err(errno_err("pipe2"));
    }
    let setup_read_fd = pipe_fds[0];
    let setup_write_fd = pipe_fds[1];

    // Block SIGCHLD, SIGTERM, SIGINT before clone so signalfd handles all events deterministically.
    let mut mask: libc::sigset_t = unsafe { std::mem::zeroed() };
    let mut prev_mask: libc::sigset_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::sigemptyset(&mut mask);
        libc::sigaddset(&mut mask, libc::SIGCHLD);
        libc::sigaddset(&mut mask, libc::SIGTERM);
        libc::sigaddset(&mut mask, libc::SIGINT);
        libc::sigprocmask(libc::SIG_BLOCK, &mask, &mut prev_mask);
    }

    let parent_pid = unsafe { libc::getpid() };
    let clone_flags = (libc::SIGCHLD | libc::CLONE_NEWUSER | libc::CLONE_NEWNS | libc::CLONE_NEWIPC)
        as libc::c_ulong;
    // SAFETY: fork-like clone with null child stack returns 0 in child and child PID in parent.
    let child_pid = unsafe { libc::syscall(libc::SYS_clone, clone_flags, 0usize) } as libc::pid_t;
    if child_pid < 0 {
        let err = io::Error::last_os_error();
        unsafe {
            libc::close(setup_read_fd);
            libc::close(setup_write_fd);
            libc::sigprocmask(libc::SIG_SETMASK, &prev_mask, std::ptr::null_mut());
        }
        return Err(format!(
            "clone(CLONE_NEWUSER | CLONE_NEWNS | CLONE_NEWIPC) failed: {err}"
        ));
    }

    if child_pid == 0 {
        unsafe { libc::close(setup_read_fd) };
        if let Some(status_fd) = config.json_status_fd {
            unsafe { libc::close(status_fd) };
        }
        setup_and_exec_child(
            config,
            host_fds,
            real_uid,
            real_gid,
            parent_pid,
            setup_write_fd,
        );
    }

    unsafe { libc::close(setup_write_fd) };
    drop(host_fds);

    if let Some(status_fd) = config.json_status_fd {
        let line = format!("{{ \"child-pid\": {child_pid} }}\n");
        let _ = write_all_fd(status_fd, line.as_bytes());
    }

    let signal_fd = unsafe { libc::signalfd(-1, &mask, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK) };
    if signal_fd < 0 {
        let err = errno_err("signalfd");
        unsafe { libc::kill(child_pid, libc::SIGKILL) };
        let _ = unsafe { libc::waitpid(child_pid, std::ptr::null_mut(), 0) };
        unsafe { libc::close(setup_read_fd) };
        return Err(err);
    }

    let mut exit_code: Option<i32> = None;
    let mut pfd = libc::pollfd {
        fd: signal_fd,
        events: libc::POLLIN,
        revents: 0,
    };

    while exit_code.is_none() {
        let pr = unsafe { libc::poll(&mut pfd, 1, -1) };
        if pr < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        let mut siginfo: libc::signalfd_siginfo = unsafe { std::mem::zeroed() };
        loop {
            let n = unsafe {
                libc::read(
                    signal_fd,
                    (&mut siginfo as *mut libc::signalfd_siginfo).cast(),
                    std::mem::size_of::<libc::signalfd_siginfo>(),
                )
            };
            if n <= 0 {
                break;
            }
            let signo = siginfo.ssi_signo as libc::c_int;
            if signo == libc::SIGTERM || signo == libc::SIGINT {
                unsafe { libc::kill(child_pid, signo) };
            }
        }
        let mut status: libc::c_int = 0;
        loop {
            let waited = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
            if waited == child_pid {
                exit_code = Some(propagate_exit_status(status));
                break;
            }
            if waited <= 0 {
                break;
            }
        }
    }

    unsafe {
        libc::close(signal_fd);
        libc::sigprocmask(libc::SIG_SETMASK, &prev_mask, std::ptr::null_mut());
    }

    let code = exit_code.unwrap_or(1);
    let mut buf = [0u8; 2];
    let mut file = unsafe { File::from_raw_fd(setup_read_fd) };
    let n = file.read(&mut buf).unwrap_or(0);
    if n == 1
        && let Some(status_fd) = config.json_status_fd
    {
        let line = format!("{{ \"exit-code\": {code} }}\n");
        let _ = write_all_fd(status_fd, line.as_bytes());
    }

    Ok(code)
}

fn current_exe_path() -> Result<PathBuf, String> {
    fs::read_link("/proc/self/exe").map_err(|err| format!("cannot read /proc/self/exe: {err}"))
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args_os()
        .skip(1)
        .map(|s| {
            OsString::from_vec(s.into_vec())
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    let exe_path = match current_exe_path() {
        Ok(p) => p,
        Err(err) => {
            eprintln!("agcoord-image: {err}");
            return ExitCode::from(125);
        }
    };
    let config = match parse_args_for_exe(&args, &exe_path) {
        Ok(None) => {
            println!("{}", identity_json());
            return ExitCode::SUCCESS;
        }
        Ok(Some(cfg)) => cfg,
        Err(err) => {
            eprintln!("agcoord-image: {err}");
            return ExitCode::from(125);
        }
    };
    match run_sandbox(&config) {
        Ok(code) => ExitCode::from((code & 0xff) as u8),
        Err(err) => {
            eprintln!("agcoord-image: {err}");
            ExitCode::from(125)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_fixture(base: &Path) -> (PathBuf, PathBuf, PathBuf) {
        let rootfs = base.join("rootfs");
        let workspace = base.join("workspace");
        let scratch = base.join("scratch");
        fs::create_dir_all(rootfs.join("usr/bin")).unwrap();
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(&scratch).unwrap();
        (rootfs, workspace, scratch)
    }

    #[test]
    fn parse_rejects_bwrap_from_plain_agcoord_image_entrypoint() {
        let dir = env::temp_dir().join(format!("agcoord-img-parse-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let (rootfs, workspace, scratch) = mk_fixture(&dir);
        let args = vec![
            "--rootfs".to_owned(),
            rootfs.display().to_string(),
            "--workspace".to_owned(),
            workspace.display().to_string(),
            "--scratch".to_owned(),
            scratch.display().to_string(),
            "--uid".to_owned(),
            "0".to_owned(),
            "--gid".to_owned(),
            "0".to_owned(),
            "--chdir".to_owned(),
            "/workspace".to_owned(),
            "--bwrap".to_owned(),
            "--".to_owned(),
            "/bin/true".to_owned(),
        ];
        let err =
            parse_args_for_exe(&args, Path::new("/usr/libexec/agcoord/agcoord-image")).unwrap_err();
        assert!(
            err.contains("agcoord-image-bwrap"),
            "unexpected error: {err}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_validates_strict_cache_mask_and_env_arguments() {
        let dir = env::temp_dir().join(format!("agcoord-img-strict-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let (rootfs, workspace, scratch) = mk_fixture(&dir);
        let base = vec![
            "--rootfs".to_owned(),
            rootfs.display().to_string(),
            "--workspace".to_owned(),
            workspace.display().to_string(),
            "--scratch".to_owned(),
            scratch.display().to_string(),
            "--uid".to_owned(),
            "1000".to_owned(),
            "--gid".to_owned(),
            "1000".to_owned(),
            "--chdir".to_owned(),
            "/workspace".to_owned(),
        ];
        let mut bad_cache = base.clone();
        bad_cache.extend([
            "--cache".to_owned(),
            format!("../bad={}", scratch.display()),
            "--".to_owned(),
            "/bin/true".to_owned(),
        ]);
        assert!(
            parse_args_for_exe(&bad_cache, Path::new("/usr/libexec/agcoord/agcoord-image"))
                .is_err()
        );

        let mut bad_mask = base.clone();
        bad_mask.extend([
            "--mask-workspace".to_owned(),
            "sub/../escape".to_owned(),
            "--".to_owned(),
            "/bin/true".to_owned(),
        ]);
        assert!(
            parse_args_for_exe(&bad_mask, Path::new("/usr/libexec/agcoord/agcoord-image")).is_err()
        );

        let mut unknown = base;
        unknown.extend([
            "--ro-bind".to_owned(),
            "/".to_owned(),
            "/".to_owned(),
            "--".to_owned(),
            "/bin/true".to_owned(),
        ]);
        assert!(
            parse_args_for_exe(&unknown, Path::new("/usr/libexec/agcoord/agcoord-image")).is_err()
        );
        let _ = fs::remove_dir_all(&dir);
    }

    fn base_args(rootfs: &Path, workspace: &Path, scratch: &Path) -> Vec<String> {
        vec![
            "--rootfs".to_owned(),
            rootfs.display().to_string(),
            "--workspace".to_owned(),
            workspace.display().to_string(),
            "--scratch".to_owned(),
            scratch.display().to_string(),
            "--uid".to_owned(),
            "1000".to_owned(),
            "--gid".to_owned(),
            "1000".to_owned(),
            "--chdir".to_owned(),
            "/workspace".to_owned(),
        ]
    }

    #[test]
    fn parse_result_cache_credentials_fixes_the_sandbox_path_and_variable() {
        let dir = env::temp_dir().join(format!("agcoord-img-credentials-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let (rootfs, workspace, scratch) = mk_fixture(&dir);
        let key = dir.join("key.json");
        fs::write(&key, b"{}").unwrap();
        let exe = Path::new("/usr/libexec/agcoord/agcoord-image");
        let with = |extra: &[&str]| {
            let mut args = base_args(&rootfs, &workspace, &scratch);
            args.extend(extra.iter().map(|word| (*word).to_owned()));
            args.extend(["--".to_owned(), "/bin/true".to_owned()]);
            parse_args_for_exe(&args, exe)
        };
        let key_text = key.display().to_string();

        // Without the flag nothing is mounted and the variable is whatever --env says.
        let plain = with(&[]).unwrap().unwrap();
        assert_eq!(plain.result_cache_credentials, None);
        assert!(!plain.env.contains_key(RESULT_CACHE_CREDENTIALS_ENV));

        let mounted = with(&["--result-cache-credentials", &key_text])
            .unwrap()
            .unwrap();
        assert_eq!(mounted.result_cache_credentials.as_deref(), Some(&*key));
        assert_eq!(
            mounted
                .env
                .get(RESULT_CACHE_CREDENTIALS_ENV)
                .map(String::as_str),
            Some("/run/agcoord/result-cache-client.json")
        );
        let explicit = with(&[
            "--result-cache-credentials",
            &key_text,
            "--env",
            "GOOGLE_APPLICATION_CREDENTIALS=/run/agcoord/result-cache-client.json",
        ])
        .unwrap()
        .unwrap();
        assert_eq!(explicit.env, mounted.env);

        // The variable can never name the host path, or any other path, beside the mount.
        let host_env = format!("GOOGLE_APPLICATION_CREDENTIALS={key_text}");
        let err = with(&["--env", &host_env, "--result-cache-credentials", &key_text]).unwrap_err();
        assert!(
            err.contains("/run/agcoord/result-cache-client.json"),
            "{err}"
        );
        let err = with(&[
            "--result-cache-credentials",
            &key_text,
            "--result-cache-credentials",
            &key_text,
        ])
        .unwrap_err();
        assert!(err.contains("at most once"), "{err}");
        let err = with(&["--result-cache-credentials"]).unwrap_err();
        assert!(err.contains("absolute host path"), "{err}");

        // A probe mounts the key too, which is how the wrapper learns that an entrypoint can.
        let mut probe = base_args(&rootfs, &workspace, &scratch);
        probe.extend([
            "--result-cache-credentials".to_owned(),
            key_text.clone(),
            "--probe".to_owned(),
        ]);
        let probed = parse_args_for_exe(&probe, exe).unwrap().unwrap();
        assert!(probed.probe_only);
        assert_eq!(probed.result_cache_credentials.as_deref(), Some(&*key));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_result_cache_credentials_refuses_anything_but_a_regular_host_file() {
        let dir = env::temp_dir().join(format!("agcoord-img-credfile-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let (rootfs, workspace, scratch) = mk_fixture(&dir);
        let key = dir.join("key.json");
        fs::write(&key, b"{}").unwrap();
        let link = dir.join("link.json");
        symlink(&key, &link).unwrap();
        let dangling = dir.join("dangling.json");
        symlink(dir.join("absent"), &dangling).unwrap();
        let exe = Path::new("/usr/libexec/agcoord/agcoord-image");
        let refused = |raw: &str| {
            let mut args = base_args(&rootfs, &workspace, &scratch);
            args.extend([
                "--result-cache-credentials".to_owned(),
                raw.to_owned(),
                "--".to_owned(),
                "/bin/true".to_owned(),
            ]);
            parse_args_for_exe(&args, exe).unwrap_err()
        };
        for path in [&link, &dangling, &dir] {
            let err = refused(&path.display().to_string());
            assert!(err.contains("must be a regular file"), "{err}");
        }
        assert!(refused("/dev/null").contains("must be a regular file"));
        let err = refused(&dir.join("absent.json").display().to_string());
        assert!(err.contains("cannot inspect"), "{err}");
        for raw in ["key.json", "./key.json", ""] {
            assert!(refused(raw).contains("absolute host path"), "{raw:?}");
        }

        // The descriptor that is mounted is pinned without following a symlink swapped in later.
        assert!(open_regular_file_fd(&key, "result-cache credentials").is_ok());
        for path in [&link, &dir] {
            let err = open_regular_file_fd(path, "result-cache credentials").unwrap_err();
            assert!(err.contains("must be a regular file"), "{err}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn batch_attribution_file_must_be_one_absolute_regular_file() {
        let dir = env::temp_dir().join(format!("agcoord-img-attribution-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let (rootfs, workspace, scratch) = mk_fixture(&dir);
        let receipt = dir.join("attribution.json");
        fs::write(&receipt, b"").unwrap();
        let link = dir.join("link.json");
        symlink(&receipt, &link).unwrap();
        let fifo = dir.join("fifo.json");
        // SAFETY: the path is a NUL-terminated string.
        assert_eq!(
            unsafe { libc::mkfifo(path_cstr(&fifo).unwrap().as_ptr(), 0o600) },
            0
        );
        let parse = |files: &[&str]| {
            let mut args: Vec<String> = [
                "--rootfs",
                rootfs.to_str().unwrap(),
                "--workspace",
                workspace.to_str().unwrap(),
                "--scratch",
                scratch.to_str().unwrap(),
                "--uid",
                "1000",
                "--gid",
                "1000",
                "--chdir",
                "/workspace",
            ]
            .map(str::to_owned)
            .to_vec();
            for file in files {
                args.extend(["--batch-attribution-file".to_owned(), (*file).to_owned()]);
            }
            args.extend(["--".to_owned(), "/bin/true".to_owned()]);
            parse_args_for_exe(&args, Path::new("/usr/libexec/agcoord/agcoord-image"))
                .map(|config| config.unwrap())
        };

        assert_eq!(parse(&[]).unwrap().batch_attribution_file, None);
        let receipt_text = receipt.to_str().unwrap();
        let config = parse(&[receipt_text]).unwrap();
        assert_eq!(
            config.batch_attribution_file.as_deref(),
            Some(receipt.as_path())
        );
        assert!(
            parse(&[receipt_text, receipt_text])
                .unwrap_err()
                .contains("at most once")
        );
        for refused in [&link, &fifo, &scratch] {
            let err = parse(&[refused.to_str().unwrap()]).unwrap_err();
            assert!(err.contains("must be a regular file"), "{err}");
        }
        assert!(
            parse(&["attribution.json"])
                .unwrap_err()
                .contains("absolute")
        );
        assert!(parse(&[dir.join("missing").to_str().unwrap()]).is_err());

        // The file is checked again where it is opened, so a later swap is refused too.
        let opened = open_host_fds(&config).unwrap();
        assert!(opened.batch_attribution.is_some());
        fs::remove_file(&receipt).unwrap();
        symlink(scratch.join("elsewhere"), &receipt).unwrap();
        assert!(open_host_fds(&config).is_err());
        fs::remove_file(&receipt).unwrap();
        fs::write(&receipt, b"").unwrap();
        let replaced = open_host_fds(&config).unwrap();
        let err = verify_host_fds_same(&opened, &replaced).unwrap_err();
        assert!(err.contains("batch attribution file"), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn identity_json_has_expected_name() {
        let out = identity_json();
        assert!(out.contains("\"name\":\"agcoord-image\""));
        assert!(out.contains("\"implementation\":\"rust-native\""));
    }

    #[test]
    fn verify_peer_apparmor_label_accepts_only_agcoord_bwrap_stack() {
        assert!(verify_peer_apparmor_label("agcoord-admitted//&agcoord-bwrap (enforce)").is_ok());
        assert!(verify_peer_apparmor_label("agcoord-admitted//&agcoord-bwrap").is_ok());
        assert!(
            verify_peer_apparmor_label("agcoord-admitted (enforce)//&agcoord-bwrap (enforce)\0")
                .is_ok()
        );
        assert!(
            verify_peer_apparmor_label("agcoord-admitted//&agcoord-bwrap-child (enforce)").is_err()
        );
        assert!(
            verify_peer_apparmor_label(
                "agcoord-admitted//&agcoord-job//&agcoord-image-bwrap-job (enforce)"
            )
            .is_err()
        );
        assert!(verify_peer_apparmor_label("agcoord-admitted//&agcoord-bwrap (complain)").is_err());
        assert!(verify_peer_apparmor_label("unconfined").is_err());
    }

    #[test]
    fn parse_and_validate_idmap_request_enforces_exact_single_id_mapping() {
        let valid = "AGCOORD_IDMAP_V1\npid=4321\nwrite_uid=1\nuid_map=0 0 1\ndeny_groups=1\ngid_map=0 0 1\nEND\n";
        let parsed = parse_and_validate_idmap_request(valid, 0, 0).expect("valid request");
        assert_eq!(parsed.pid, 4321);
        assert!(parsed.write_uid);
        assert!(parsed.deny_groups);
        assert_eq!(parsed.uid_map, "0 0 1\n");
        assert_eq!(parsed.gid_map, "0 0 1\n");

        // Sub-mapping another inner UID (e.g. `bwrap --uid 1000` inside `User: "0:0"`) is valid
        // because lower_first is still strictly the container's own `uid=0`.
        let remapped = "AGCOORD_IDMAP_V1\npid=4321\nwrite_uid=1\nuid_map=1000 0 1\ndeny_groups=1\ngid_map=1000 0 1\nEND\n";
        let parsed_remap =
            parse_and_validate_idmap_request(remapped, 0, 0).expect("remap to lower 0");
        assert_eq!(parsed_remap.uid_map, "1000 0 1\n");

        // Disallow range > 1, mismatched lower UID, zero PID, or extra fields.
        let wide = "AGCOORD_IDMAP_V1\npid=4321\nwrite_uid=1\nuid_map=0 0 2\ndeny_groups=1\ngid_map=0 0 1\nEND\n";
        assert!(parse_and_validate_idmap_request(wide, 0, 0).is_err());

        let wrong_lower = "AGCOORD_IDMAP_V1\npid=4321\nwrite_uid=1\nuid_map=0 1000 1\ndeny_groups=1\ngid_map=0 0 1\nEND\n";
        assert!(parse_and_validate_idmap_request(wrong_lower, 0, 0).is_err());

        let zero_pid = "AGCOORD_IDMAP_V1\npid=0\nwrite_uid=1\nuid_map=0 0 1\ndeny_groups=1\ngid_map=0 0 1\nEND\n";
        assert!(parse_and_validate_idmap_request(zero_pid, 0, 0).is_err());

        let write_uid_without_deny = "AGCOORD_IDMAP_V1\npid=4321\nwrite_uid=1\nuid_map=0 0 1\ndeny_groups=0\ngid_map=0 0 1\nEND\n";
        assert!(parse_and_validate_idmap_request(write_uid_without_deny, 0, 0).is_err());
    }

    #[test]
    fn idmap_socket_roundtrip_transfers_fd_and_payload() {
        let mut sp = [-1 as RawFd; 2];
        assert_eq!(
            unsafe {
                libc::socketpair(
                    libc::AF_UNIX,
                    libc::SOCK_STREAM | libc::SOCK_CLOEXEC,
                    0,
                    sp.as_mut_ptr(),
                )
            },
            0
        );
        let sock_r = unsafe { OwnedFd::from_raw_fd(sp[0]) };
        let sock_w = unsafe { OwnedFd::from_raw_fd(sp[1]) };
        let sample = File::open("/dev/null").expect("open /dev/null");
        let mut sample_st: libc::stat = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe { libc::fstat(sample.as_raw_fd(), &mut sample_st) },
            0
        );

        send_fd_with_byte(sock_w.as_raw_fd(), sample.as_raw_fd()).expect("send_fd_with_byte");
        drop(sock_w);
        let (bytes, recv_fd) =
            recv_message_with_fd(sock_r.as_raw_fd(), 16, None).expect("recv_message_with_fd");
        assert_eq!(bytes, b"U");
        let recv_fd = recv_fd.expect("received fd");
        let mut recv_st: libc::stat = unsafe { std::mem::zeroed() };
        assert_eq!(unsafe { libc::fstat(recv_fd.as_raw_fd(), &mut recv_st) }, 0);
        assert_eq!(
            (recv_st.st_dev, recv_st.st_ino),
            (sample_st.st_dev, sample_st.st_ino)
        );

        let sock_name = generate_idmap_socket_name(unsafe { libc::getpid() }).expect("socket name");
        let listener = bind_abstract_idmap_listener(&sock_name).expect("bind abstract socket");
        let client =
            unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
        assert!(client >= 0);
        let client = unsafe { OwnedFd::from_raw_fd(client) };
        let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
        for (idx, &b) in sock_name.as_bytes().iter().enumerate() {
            addr.sun_path[1 + idx] = b as libc::c_char;
        }
        let addr_len = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + 1 + sock_name.len())
            as libc::socklen_t;
        assert_eq!(
            unsafe {
                libc::connect(
                    client.as_raw_fd(),
                    (&addr as *const libc::sockaddr_un).cast(),
                    addr_len,
                )
            },
            0
        );

        let conn_raw = unsafe {
            libc::accept4(
                listener.as_raw_fd(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                libc::SOCK_CLOEXEC,
            )
        };
        assert!(conn_raw >= 0);
        let conn = unsafe { OwnedFd::from_raw_fd(conn_raw) };
        let payload = b"AGCOORD_IDMAP_V1\npid=123\nwrite_uid=1\nuid_map=0 0 1\ndeny_groups=1\ngid_map=0 0 1\nEND\n";
        assert_eq!(
            unsafe {
                libc::send(
                    client.as_raw_fd(),
                    payload.as_ptr().cast(),
                    payload.len(),
                    0,
                )
            },
            payload.len() as isize
        );
        let (rx, _) =
            recv_message_with_fd(conn.as_raw_fd(), IDMAP_MAX_REQUEST_BYTES, Some(b"\nEND\n"))
                .expect("recv payload");
        let parsed =
            parse_and_validate_idmap_request(std::str::from_utf8(&rx).unwrap(), 0, 0).unwrap();
        assert_eq!(parsed.pid, 123);
    }

    #[test]
    fn trusted_root_ids_handles_init_and_tmpfs_user_namespaces() {
        assert_eq!(
            trusted_root_ids_for_maps(
                "0 0 4294967295\n",
                "0 0 4294967295\n",
                1001,
                1001,
                65534,
                65534
            ),
            (0, 0)
        );
        assert_eq!(
            trusted_root_ids_for_maps("0 1001 1\n", "0 1001 1\n", 0, 0, 65534, 65534),
            (0, 0)
        );
        assert_eq!(
            trusted_root_ids_for_maps(
                "      1001       1001          1\n",
                "      1001       1001          1\n",
                1001,
                1001,
                65534,
                65534
            ),
            (65534, 65534)
        );
        assert_eq!(
            trusted_root_ids_for_maps(
                "1001 1001 1\n2000 2000 1\n",
                "1001 1001 1\n",
                1001,
                1001,
                65534,
                65534
            ),
            (0, 0)
        );
    }

    #[test]
    fn ensure_regular_file_at_replaces_symlinks_and_opens_exec_only() {
        let dir = env::temp_dir().join(format!("agcoord-img-reg-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir temp dir");
        let dir_fd = open_path_fd(&dir, false).expect("open temp dir");

        let created = ensure_regular_file_at(dir_fd.as_raw_fd(), "bwrap").expect("create regular");
        drop(created);
        assert!(dir.join("bwrap").is_file());

        // Exec-only regular file (0111) still opens via O_PATH without copying up / EACCES.
        fs::set_permissions(dir.join("bwrap"), fs::Permissions::from_mode(0o111))
            .expect("chmod 0111");
        let exec_only =
            ensure_regular_file_at(dir_fd.as_raw_fd(), "bwrap").expect("open exec-only");
        drop(exec_only);
        fs::set_permissions(dir.join("bwrap"), fs::Permissions::from_mode(0o755))
            .expect("restore perms");
        fs::remove_file(dir.join("bwrap")).expect("remove");

        // Symlink must be unlinked and replaced by a regular file without touching symlink target.
        let target = dir.join("outside-target");
        fs::write(&target, b"keep").expect("write target");
        symlink(&target, dir.join("bwrap")).expect("create symlink");
        let replaced =
            ensure_regular_file_at(dir_fd.as_raw_fd(), "bwrap").expect("replace symlink");
        drop(replaced);
        let meta = fs::symlink_metadata(dir.join("bwrap")).expect("meta");
        assert!(meta.is_file() && !meta.file_type().is_symlink());
        assert_eq!(fs::read(&target).expect("read target"), b"keep");

        // Directory target must be refused clearly.
        fs::create_dir(dir.join("subdir")).expect("mkdir subdir");
        let err = ensure_regular_file_at(dir_fd.as_raw_fd(), "subdir").unwrap_err();
        assert!(err.contains("cannot overwrite directory"), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn idmap_proc_binding_checks_lineage_userns_and_setgroups() {
        let self_pid = std::process::id();
        let parent_pid = std::os::unix::process::parent_id();
        let self_uid = unsafe { libc::geteuid() };
        let self_gid = unsafe { libc::getegid() };
        let proc_fd = open_proc_dir(self_pid).expect("open /proc/self");

        // Same pid as peer (parent userns) must be rejected; strict parent/descendant passes.
        assert!(
            verify_proc_is_strict_descendant(
                proc_fd.as_raw_fd(),
                self_pid,
                self_pid,
                self_uid,
                self_gid
            )
            .is_err()
        );
        if parent_pid > 1 {
            verify_proc_is_strict_descendant(
                proc_fd.as_raw_fd(),
                self_pid,
                parent_pid,
                self_uid,
                self_gid,
            )
            .expect("direct parent pid matches");
            assert!(
                verify_proc_is_strict_descendant(
                    proc_fd.as_raw_fd(),
                    self_pid,
                    parent_pid,
                    self_uid.wrapping_add(1),
                    self_gid,
                )
                .is_err()
            );
        }
        assert!(
            verify_proc_is_strict_descendant(
                proc_fd.as_raw_fd(),
                self_pid,
                u32::MAX,
                self_uid,
                self_gid,
            )
            .is_err()
        );

        let userns_fd = unsafe {
            libc::openat(
                proc_fd.as_raw_fd(),
                c"ns/user".as_ptr(),
                libc::O_RDONLY | libc::O_CLOEXEC,
            )
        };
        assert!(userns_fd >= 0);
        let userns_fd = unsafe { OwnedFd::from_raw_fd(userns_fd) };
        verify_proc_userns_matches(proc_fd.as_raw_fd(), userns_fd.as_raw_fd(), false)
            .expect("matching ns/user inode accepted");
        verify_proc_userns_matches(proc_fd.as_raw_fd(), userns_fd.as_raw_fd(), true)
            .expect("matching ns/user inode accepted when apparmor flag is set");

        let devnull = File::open("/dev/null").expect("open /dev/null");
        assert!(
            verify_proc_userns_matches(proc_fd.as_raw_fd(), devnull.as_raw_fd(), false).is_err()
        );
        assert!(
            verify_proc_userns_matches(proc_fd.as_raw_fd(), devnull.as_raw_fd(), true).is_err()
        );

        // Current process's own /proc/self has non-empty uid_map/gid_map so it must be rejected.
        assert!(verify_proc_map_state_via_proc_fd(proc_fd.as_raw_fd(), true, self_uid).is_err());

        let dir = env::temp_dir().join(format!("agcoord-img-proc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("mkdir mock proc dir");
        let mock_fd = open_path_fd(&dir, false).expect("open mock proc dir");

        // Fresh unmapped child userns: empty uid_map + empty gid_map passes for write_uid=true.
        fs::write(dir.join("uid_map"), b"").expect("write empty uid_map");
        fs::write(dir.join("gid_map"), b"").expect("write empty gid_map");
        verify_proc_map_state_via_proc_fd(mock_fd.as_raw_fd(), true, 0).expect("empty maps ok");

        // Existing uid_map rejects write_uid=true; accepts single-ID fallback write_uid=false.
        fs::write(dir.join("uid_map"), b"         0          0          1\n")
            .expect("write mapped uid_map");
        assert!(verify_proc_map_state_via_proc_fd(mock_fd.as_raw_fd(), true, 0).is_err());
        verify_proc_map_state_via_proc_fd(mock_fd.as_raw_fd(), false, 0)
            .expect("single-ID uid_map + empty gid_map passes for gid_map fallback");
        assert!(
            verify_proc_map_state_via_proc_fd(mock_fd.as_raw_fd(), false, 1000).is_err(),
            "mismatched lower uid in existing uid_map must fail"
        );

        fs::write(dir.join("gid_map"), b"         0          0          1\n")
            .expect("write mapped gid_map");
        assert!(verify_proc_map_state_via_proc_fd(mock_fd.as_raw_fd(), false, 0).is_err());

        fs::write(dir.join("setgroups"), b"allow\n").expect("write allow");
        assert!(ensure_setgroups_denied_via_proc_fd(mock_fd.as_raw_fd(), false).is_err());

        ensure_setgroups_denied_via_proc_fd(mock_fd.as_raw_fd(), true)
            .expect("write deny via proc_fd");
        assert_eq!(
            fs::read_to_string(dir.join("setgroups")).unwrap().trim(),
            "deny"
        );
        ensure_setgroups_denied_via_proc_fd(mock_fd.as_raw_fd(), false)
            .expect("already-denied setgroups accepted");

        fs::remove_file(dir.join("setgroups")).expect("unlink setgroups");
        let target = dir.join("sym-target");
        fs::write(&target, b"keep").expect("write symlink target");
        symlink(&target, dir.join("setgroups")).expect("symlink setgroups");
        assert!(ensure_setgroups_denied_via_proc_fd(mock_fd.as_raw_fd(), true).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"keep");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn parse_accepts_read_only_rootfs_for_plain_and_bwrap_entrypoints() {
        let dir = env::temp_dir().join(format!("agcoord-img-ro-parse-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let (rootfs, workspace, scratch) = mk_fixture(&dir);
        let nested = dir.join("nested-bwrap");
        fs::create_dir_all(nested.join("usr/bin")).unwrap();
        let bwrap_bin = nested.join("usr/bin/bwrap");
        fs::write(&bwrap_bin, b"#!/bin/sh\nexit 0\n").unwrap();
        fs::set_permissions(&nested, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(nested.join("usr"), fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(nested.join("usr/bin"), fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&bwrap_bin, fs::Permissions::from_mode(0o755)).unwrap();

        let base = vec![
            "--rootfs".to_owned(),
            rootfs.display().to_string(),
            "--workspace".to_owned(),
            workspace.display().to_string(),
            "--scratch".to_owned(),
            scratch.display().to_string(),
            "--uid".to_owned(),
            "1000".to_owned(),
            "--gid".to_owned(),
            "1000".to_owned(),
            "--chdir".to_owned(),
            "/workspace".to_owned(),
        ];

        let mut default_args = base.clone();
        default_args.extend(["--".to_owned(), "/bin/true".to_owned()]);
        let default_cfg = parse_args_for_exe(
            &default_args,
            Path::new("/usr/libexec/agcoord/agcoord-image"),
        )
        .unwrap()
        .unwrap();
        assert!(!default_cfg.read_only_rootfs);
        assert!(!default_cfg.enable_bwrap);

        let mut ro_plain_args = base.clone();
        ro_plain_args.extend([
            "--read-only-rootfs".to_owned(),
            "--".to_owned(),
            "/bin/true".to_owned(),
        ]);
        let ro_plain_cfg = parse_args_for_exe(
            &ro_plain_args,
            Path::new("/usr/libexec/agcoord/agcoord-image"),
        )
        .unwrap()
        .unwrap();
        assert!(ro_plain_cfg.read_only_rootfs);
        assert!(!ro_plain_cfg.enable_bwrap);

        let mut ro_bwrap_args = base;
        ro_bwrap_args.extend([
            "--bwrap".to_owned(),
            "--read-only-rootfs".to_owned(),
            "--nested-bwrap-dir".to_owned(),
            nested.display().to_string(),
            "--".to_owned(),
            "/bin/true".to_owned(),
        ]);
        let ro_bwrap_cfg = parse_args_for_exe(
            &ro_bwrap_args,
            Path::new("/usr/libexec/agcoord/agcoord-image-bwrap"),
        )
        .unwrap()
        .unwrap();
        assert!(ro_bwrap_cfg.read_only_rootfs);
        assert!(ro_bwrap_cfg.enable_bwrap);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn classify_writable_home_rel_handles_exclusions_and_edge_cases() {
        // Absent, empty, relative, root, dot, and dot-dot paths are excluded.
        for excluded in [
            None,
            Some(""),
            Some("home/builder"),
            Some("."),
            Some(".."),
            Some("/"),
            Some("///"),
            Some("/."),
            Some("/.."),
            Some("/home/./builder"),
            Some("/home/../builder"),
            Some("/workspace/.."),
            Some("/home/builder\0bad"),
            // Explicitly excluded mount trees and subtrees.
            Some("/workspace"),
            Some("/workspace/"),
            Some("/workspace/sub"),
            Some("/tmp"),
            Some("/tmp/"),
            Some("/tmp/home"),
            Some("/var/tmp"),
            Some("/var/tmp/"),
            Some("/var/tmp/sub"),
            Some("/cache"),
            Some("/cache/pip"),
            Some("/dev"),
            Some("/dev/shm"),
            Some("/proc"),
            Some("/proc/self"),
            Some("/sys"),
            Some("/sys/fs"),
        ] {
            assert_eq!(
                classify_writable_home_rel(excluded),
                None,
                "expected {excluded:?} to be excluded"
            );
        }

        // Standard homes and prefix-boundary neighbors remain eligible.
        for (raw, expected) in [
            ("/root", "root"),
            ("/home/builder", "home/builder"),
            ("/home/builder/", "home/builder"),
            ("/opt/app/user", "opt/app/user"),
            ("/nonexistent", "nonexistent"),
            ("/var", "var"),
            ("/var/www", "var/www"),
            ("/var/lib/postgresql", "var/lib/postgresql"),
            ("/var/tmp2", "var/tmp2"),
            ("/workspace2", "workspace2"),
            ("/tmpdir", "tmpdir"),
            ("/cachedir", "cachedir"),
            ("/devel", "devel"),
            ("/process", "process"),
            ("/system", "system"),
        ] {
            assert_eq!(
                classify_writable_home_rel(Some(raw)).as_deref(),
                Some(expected),
                "unexpected classification for {raw:?}"
            );
        }
    }

    #[test]
    fn inspect_host_rootfs_dir_distinguishes_existing_missing_and_symlink_or_file() {
        let dir = env::temp_dir().join(format!("agcoord-img-home-dir-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let rootfs = dir.join("rootfs");
        let outside = dir.join("outside");
        fs::create_dir_all(rootfs.join("home/builder")).unwrap();
        fs::set_permissions(
            rootfs.join("home/builder"),
            fs::Permissions::from_mode(0o700),
        )
        .unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::write(rootfs.join("home/notadir"), b"file").unwrap();
        symlink(&outside, rootfs.join("home/escape")).unwrap();
        symlink(&outside, rootfs.join("symparent")).unwrap();

        let rootfs_fd = open_path_fd(&rootfs, false).unwrap();

        let existing = inspect_host_rootfs_dir(rootfs_fd.as_raw_fd(), "home/builder")
            .expect("valid dir")
            .expect("dir exists");
        assert_eq!(existing.1, 0o700);

        fs::set_permissions(
            rootfs.join("home/builder"),
            fs::Permissions::from_mode(0o4755),
        )
        .unwrap();
        let masked = inspect_host_rootfs_dir(rootfs_fd.as_raw_fd(), "home/builder")
            .expect("valid dir with special bit")
            .expect("dir exists");
        assert_eq!(masked.1, 0o755);

        assert!(
            inspect_host_rootfs_dir(rootfs_fd.as_raw_fd(), "home/missing")
                .expect("missing leaf ok")
                .is_none()
        );
        assert!(
            inspect_host_rootfs_dir(rootfs_fd.as_raw_fd(), "nonexistent/deep/user")
                .expect("missing ancestor ok")
                .is_none()
        );

        let sym_leaf = inspect_host_rootfs_dir(rootfs_fd.as_raw_fd(), "home/escape").unwrap_err();
        assert!(
            sym_leaf.contains("symlink along HOME path refused"),
            "{sym_leaf}"
        );

        let sym_inter =
            inspect_host_rootfs_dir(rootfs_fd.as_raw_fd(), "symparent/user").unwrap_err();
        assert!(
            sym_inter.contains("symlink along HOME path refused"),
            "{sym_inter}"
        );

        let file_leaf = inspect_host_rootfs_dir(rootfs_fd.as_raw_fd(), "home/notadir").unwrap_err();
        assert!(
            file_leaf.contains("non-directory along HOME path refused"),
            "{file_leaf}"
        );
        let file_inter =
            inspect_host_rootfs_dir(rootfs_fd.as_raw_fd(), "home/notadir/sub").unwrap_err();
        assert!(
            file_inter.contains("non-directory along HOME path refused"),
            "{file_inter}"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
