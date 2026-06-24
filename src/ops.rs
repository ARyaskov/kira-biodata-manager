use std::collections::HashSet;
use std::path::Path;

use rayon::prelude::*;
use serde::Serialize;
use walkdir::WalkDir;

use crate::config::ResolvedConfig;
use crate::error::KiraError;
use crate::lock::Lockfile;
use crate::store::Store;

#[derive(Debug, Clone, Serialize)]
pub struct PruneReport {
    pub removed: Vec<String>,
    pub kept: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct GcReport {
    pub before_bytes: u64,
    pub after_bytes: u64,
    pub removed: Vec<String>,
}

pub fn prune_project(store: &Store, config: &ResolvedConfig) -> Result<PruneReport, KiraError> {
    let metadata = Store::list_metadata(store.project_root())?;
    let wanted: HashSet<(String, String)> = build_wanted(config);
    let mut removed = Vec::new();
    let mut kept = 0;
    for meta in metadata {
        if wanted.contains(&(meta.dataset_type.clone(), meta.id.clone())) {
            kept += 1;
            continue;
        }
        let target = std::path::Path::new(&meta.resolved_path);
        let removed_one = if target.is_dir() {
            std::fs::remove_dir_all(target).is_ok()
        } else if target.is_file() {
            std::fs::remove_file(target).is_ok()
        } else {
            false
        };
        if removed_one {
            let meta_json = store.project_metadata_path(&meta.dataset_type, &meta.id);
            let _ = std::fs::remove_file(meta_json.as_std_path());
            removed.push(format!("{}:{}", meta.dataset_type, meta.id));
        }
    }
    if !removed.is_empty() {
        let lock_path = Lockfile::project_path(store.project_root());
        let mut lock = Lockfile::load(&lock_path)?;
        for entry in &removed {
            if let Some((dt, id)) = entry.split_once(':') {
                lock.remove(dt, id);
            }
        }
        lock.save(&lock_path)?;
    }
    Ok(PruneReport { removed, kept })
}

pub fn gc_cache(store: &Store, max_bytes: u64) -> Result<GcReport, KiraError> {
    let cache_root = store.cache_root().as_std_path().to_path_buf();
    if !cache_root.exists() {
        return Ok(GcReport {
            before_bytes: 0,
            after_bytes: 0,
            removed: Vec::new(),
        });
    }
    let before_bytes = dir_size(&cache_root)?;
    if before_bytes <= max_bytes {
        return Ok(GcReport {
            before_bytes,
            after_bytes: before_bytes,
            removed: Vec::new(),
        });
    }
    let mut entries: Vec<(std::path::PathBuf, std::time::SystemTime, u64)> = Vec::new();
    for sub in std::fs::read_dir(&cache_root)
        .map_err(|err| KiraError::Filesystem(err.to_string()))?
        .flatten()
    {
        let path = sub.path();
        if !path.is_dir() {
            continue;
        }
        for child in std::fs::read_dir(&path)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?
            .flatten()
        {
            let cp = child.path();
            let modified = child
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
            let size = if cp.is_dir() {
                dir_size(&cp)?
            } else {
                child.metadata().map(|m| m.len()).unwrap_or(0)
            };
            entries.push((cp, modified, size));
        }
    }
    entries.sort_by_key(|(_, m, _)| *m);

    let mut current = before_bytes;
    let mut removed = Vec::new();
    for (path, _, size) in entries {
        if current <= max_bytes {
            break;
        }
        let res = if path.is_dir() {
            std::fs::remove_dir_all(&path)
        } else {
            std::fs::remove_file(&path)
        };
        if res.is_ok() {
            current = current.saturating_sub(size);
            removed.push(path.to_string_lossy().to_string());
        }
    }
    let after_bytes = dir_size(&cache_root).unwrap_or(current);
    Ok(GcReport {
        before_bytes,
        after_bytes,
        removed,
    })
}

pub fn dir_size(root: &Path) -> Result<u64, KiraError> {
    let total: u64 = WalkDir::new(root)
        .into_iter()
        .filter_map(|e| e.ok())
        .par_bridge()
        .filter(|e| e.file_type().is_file())
        .filter_map(|e| e.metadata().ok().map(|m| m.len()))
        .sum();
    Ok(total)
}

fn build_wanted(config: &ResolvedConfig) -> HashSet<(String, String)> {
    let mut set = HashSet::new();
    for p in &config.proteins {
        set.insert(("protein".to_string(), p.id.as_str().to_string()));
    }
    for g in &config.genomes {
        set.insert(("genome".to_string(), g.accession.as_str().to_string()));
    }
    for s in &config.srr {
        set.insert(("srr".to_string(), s.id.as_str().to_string()));
    }
    for u in &config.uniprot {
        set.insert(("uniprot".to_string(), u.id.as_str().to_string()));
    }
    for d in &config.doi {
        set.insert(("doi".to_string(), d.id.as_str().to_string()));
    }
    set
}
