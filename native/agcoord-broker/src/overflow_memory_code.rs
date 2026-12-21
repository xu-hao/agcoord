//! Identity of the Python code behind a cached executor declaration. Resolve with
//! that interpreter once, then stat its package; package upgrades need no broker restart.
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

pub fn stamp(path: &Path, hash: &mut impl Hasher) {
    path.hash(hash);
    std::fs::canonicalize(path).ok().hash(hash);
    if let Ok(m) = path.metadata() {
        (
            m.dev(),
            m.ino(),
            m.size(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
            .hash(hash);
    }
}

struct Locations {
    roots: Vec<PathBuf>,
    search: Vec<PathBuf>,
}
struct Cached {
    locations: Option<Locations>,
    watch: Vec<PathBuf>,
    stamp: u64,
    checked: Instant,
}

fn watched(paths: &[PathBuf]) -> u64 {
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    for path in paths {
        stamp(path, &mut hash);
    }
    hash.finish()
}

/// A child may retain stdout after its parent exits. Never wait for pipe EOF:
/// read nonblocking, bound output and elapsed time, and stop the entire probe group.
pub fn output(command: &mut std::process::Command) -> Option<Vec<u8>> {
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;
    let mut child = command
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let mut pipe = child.stdout.take()?;
    // SAFETY: the descriptor belongs to this live pipe and F_SETFL accepts O_NONBLOCK.
    let nonblocking = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut bytes = Vec::new();
    let success = loop {
        if nonblocking < 0 || Instant::now() >= deadline || bytes.len() > 65536 {
            break false;
        }
        let mut buffer = [0u8; 4096];
        match pipe.read(&mut buffer) {
            Ok(n) => bytes.extend_from_slice(&buffer[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => (),
            Err(_) => break false,
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                // Drain only bytes already available; descendants cannot hold this open.
                let complete = pipe.take(65537).read_to_end(&mut bytes).is_ok();
                break status.success() && complete && bytes.len() <= 65536;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(5)),
            Err(_) => break false,
        }
    };
    let _ = crate::platform::signal_process_group(child.id(), libc::SIGKILL);
    let _ = child.wait();
    success.then_some(bytes)
}

fn locate(
    executable: &Path,
    environment: &BTreeMap<String, String>,
    script_directory: Option<&Path>,
) -> Option<Locations> {
    let output = output(
        std::process::Command::new(executable)
            .env_clear()
            .envs(environment)
            .args([
                "-c",
                r#"
import importlib.util, json, os, sys
if sys.argv[1] and not sys.flags.safe_path: sys.path[0] = sys.argv[1]
s = importlib.util.find_spec('agcoord')
roots = list(s.submodule_search_locations or [s.origin]) if s else []
print(json.dumps(dict(roots=roots, search=[os.path.abspath(p) for p in sys.path])))
"#,
            ])
            .arg(script_directory.unwrap_or_else(|| Path::new(""))),
    )?;
    let mut fields: BTreeMap<String, Vec<PathBuf>> = serde_json::from_slice(&output).ok()?;
    if fields.len() != 2 {
        return None;
    }
    let locations = Locations {
        roots: fields.remove("roots")?,
        search: fields.remove("search")?,
    };
    locations
        .roots
        .iter()
        .chain(&locations.search)
        .all(|p| p.is_absolute())
        .then_some(locations)
}

fn code(path: &Path, hash: &mut impl Hasher, depth: usize) -> Option<()> {
    if depth > 32 {
        return None;
    }
    if path.is_dir() {
        // Imports create bytecode caches; those are not a package upgrade. Sort
        // entries so filesystem iteration order cannot invalidate a declaration.
        let mut entries = std::fs::read_dir(path)
            .ok()?
            .map(|e| e.map(|e| e.path()))
            .collect::<std::io::Result<Vec<_>>>()
            .ok()?;
        entries.sort();
        for entry in entries {
            if entry.file_name().is_some_and(|n| n == "__pycache__") {
                continue;
            }
            if entry.is_dir()
                || entry
                    .extension()
                    .is_some_and(|e| matches!(e.to_str(), Some("py" | "pyc" | "so")))
            {
                code(&entry, hash, depth + 1)?;
            }
        }
    } else {
        path.metadata().ok()?;
        stamp(path, hash);
    }
    Some(())
}

pub fn identity(
    base: u64,
    executable: &Path,
    environment: &BTreeMap<String, String>,
    script_directory: Option<&Path>,
) -> Option<u64> {
    static CACHE: OnceLock<Mutex<BTreeMap<u64, Cached>>> = OnceLock::new();
    let mut cache = CACHE
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .unwrap();
    let refresh = cache.get(&base).is_none_or(|v| {
        v.stamp != watched(&v.watch)
            || (v.locations.is_none() && v.checked.elapsed() >= Duration::from_secs(60))
    });
    if refresh {
        let locations = locate(executable, environment, script_directory);
        let mut watch = Vec::new();
        if let Some(locations) = &locations {
            watch.extend(locations.roots.clone());
            watch.extend(locations.search.clone());
            for directory in &locations.search {
                if let Ok(entries) = std::fs::read_dir(directory) {
                    watch.extend(
                        entries
                            .flatten()
                            .map(|e| e.path())
                            .filter(|p| p.extension().is_some_and(|e| e == "pth")),
                    );
                }
            }
        }
        if cache.len() >= 256 {
            cache.clear();
        }
        cache.insert(
            base,
            Cached {
                locations,
                stamp: watched(&watch),
                watch,
                checked: Instant::now(),
            },
        );
    }
    let locations = cache.get(&base)?.locations.as_ref()?;
    if locations.roots.is_empty() {
        return None;
    }
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    for root in &locations.roots {
        root.hash(&mut hash);
        code(root, &mut hash, 0)?;
    }
    Some(hash.finish())
}
