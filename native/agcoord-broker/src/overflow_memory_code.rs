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

fn locate(
    executable: &Path,
    environment: &BTreeMap<String, String>,
    script_directory: Option<&Path>,
) -> Option<Locations> {
    let output = std::process::Command::new("/usr/bin/timeout")
        .env_clear()
        .envs(environment)
        .args(["--kill-after=1", "2"])
        .arg(executable)
        .args([
            "-c",
            r#"
import importlib.util, json, os, sys
if sys.argv[1]: sys.path[0] = sys.argv[1]
s = importlib.util.find_spec('agcoord')
roots = list(s.submodule_search_locations or [s.origin]) if s else []
print(json.dumps(dict(roots=roots, search=[os.path.abspath(p) for p in sys.path])))
"#,
        ])
        .arg(script_directory.unwrap_or_else(|| Path::new("")))
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let mut fields: BTreeMap<String, Vec<PathBuf>> = serde_json::from_slice(&output.stdout).ok()?;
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
