use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use rayon::prelude::*;
use serde::Serialize;
use serde_json::Value;
use walkdir::WalkDir;

use crate::config::ResolvedConfig;
use crate::domain::DatasetSpecifier;
use crate::error::KiraError;
use crate::lock::Lockfile;
use crate::store::{LAST_USED_MARKER, Store};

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
    pub orphaned_metadata_removed: usize,
}

/// Removes project datasets that are neither listed in the config nor
/// resolved from one of its DOIs.
pub fn prune_project(store: &Store, config: &ResolvedConfig) -> Result<PruneReport, KiraError> {
    let _guard = store.lock_project()?;
    let lock_path = Lockfile::project_path(store.project_root());
    crate::publication::recover(store, &lock_path)?;
    let metadata = Store::list_metadata(store.project_root())?;
    let (wanted, doi_targets) = build_wanted(store, config);
    let is_wanted = |meta: &crate::store::Metadata| {
        wanted.contains(&Lockfile::key(
            &meta.dataset_type,
            &meta.id,
            meta.format.as_deref(),
        )) || doi_targets.contains(&Lockfile::key(&meta.dataset_type, &meta.id, None))
    };
    let kept_paths: HashSet<_> = metadata
        .iter()
        .filter(|meta| is_wanted(meta))
        .map(|meta| meta.resolved_path.clone())
        .collect();
    let mut removed = Vec::new();
    let mut kept = 0;
    for meta in metadata {
        if is_wanted(&meta) {
            kept += 1;
            continue;
        }
        let target = Path::new(&meta.resolved_path);
        let removed_one = if kept_paths.contains(&meta.resolved_path) {
            true
        } else if target.is_dir() {
            std::fs::remove_dir_all(target).is_ok()
        } else if target.is_file() {
            std::fs::remove_file(target).is_ok()
        } else {
            true
        };
        if removed_one {
            let meta_json = store.project_metadata_path_fmt(
                &meta.dataset_type,
                &meta.id,
                meta.format.as_deref(),
            );
            let _ = std::fs::remove_file(meta_json.as_std_path());
            // protein: sibling metadata files live next to the structure
            if let Some(parent) = target.parent()
                && meta.dataset_type == "protein"
                && std::fs::read_dir(parent)
                    .map(|mut d| d.next().is_none())
                    .unwrap_or(false)
            {
                let _ = std::fs::remove_dir(parent);
            }
            removed.push(Lockfile::key(
                &meta.dataset_type,
                &meta.id,
                meta.format.as_deref(),
            ));
        }
    }
    if !removed.is_empty() {
        let mut lock = Lockfile::load(&lock_path)?;
        for entry in &removed {
            lock.entries.remove(entry);
        }
        lock.save(&lock_path)?;
    }
    removed.sort();
    removed.dedup();
    Ok(PruneReport { removed, kept })
}

/// Garbage-collects the global cache down to `max_bytes`, least recently used
/// first ("used" = last fetch that hit or filled the entry). Orphaned cache
/// metadata records are removed as well.
pub fn gc_cache(store: &Store, max_bytes: u64) -> Result<GcReport, KiraError> {
    let cache_root = store.cache_root().as_std_path().to_path_buf();
    if !cache_root.exists() {
        return Ok(GcReport {
            before_bytes: 0,
            after_bytes: 0,
            removed: Vec::new(),
            orphaned_metadata_removed: 0,
        });
    }
    let _guard = store.lock_cache(false)?;
    let before_bytes = dir_size(&cache_root)?;
    let mut removed = Vec::new();
    if before_bytes > max_bytes {
        let mut entries: Vec<(PathBuf, SystemTime, u64)> = Vec::new();
        for sub in std::fs::read_dir(&cache_root)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?
            .flatten()
        {
            let path = sub.path();
            let name = sub.file_name().to_string_lossy().to_string();
            if !path.is_dir() || name == "metadata" || name == "logs" || name.starts_with('.') {
                continue;
            }
            for child in std::fs::read_dir(&path)
                .map_err(|err| KiraError::Filesystem(err.to_string()))?
                .flatten()
            {
                let cp = child.path();
                if child.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                let last_used = last_used(&cp);
                let size = if cp.is_dir() {
                    dir_size(&cp)?
                } else {
                    child.metadata().map(|m| m.len()).unwrap_or(0)
                };
                entries.push((cp, last_used, size));
            }
        }
        entries.sort_by_key(|(_, m, _)| *m);

        let mut current = before_bytes;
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
    }
    let orphaned_metadata_removed = remove_orphaned_metadata(store.cache_root())?;
    let after_bytes = dir_size(&cache_root)?;
    Ok(GcReport {
        before_bytes,
        after_bytes,
        removed,
        orphaned_metadata_removed,
    })
}

/// Marker mtime when present, directory mtime otherwise.
fn last_used(path: &Path) -> SystemTime {
    let marker = path.join(LAST_USED_MARKER);
    std::fs::metadata(&marker)
        .or_else(|_| std::fs::metadata(path))
        .and_then(|m| m.modified())
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

/// Deletes `metadata/<type>/<id>.json` records whose dataset is gone.
pub fn remove_orphaned_metadata(root: &camino::Utf8Path) -> Result<usize, KiraError> {
    let metadata_root = root.join("metadata");
    if !metadata_root.as_std_path().exists() {
        return Ok(0);
    }
    let mut removed = 0usize;
    for entry in WalkDir::new(metadata_root.as_std_path())
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file() && e.path().extension().is_some_and(|x| x == "json"))
    {
        let Some(path) = camino::Utf8Path::from_path(entry.path()) else {
            continue;
        };
        let Some(meta) = Store::read_metadata(root, path) else {
            continue;
        };
        if !Path::new(&meta.resolved_path).exists() && std::fs::remove_file(entry.path()).is_ok() {
            removed += 1;
        }
    }
    Ok(removed)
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

fn build_wanted(store: &Store, config: &ResolvedConfig) -> (HashSet<String>, HashSet<String>) {
    let mut exact = HashSet::new();
    let mut doi_targets = HashSet::new();
    for request in config.requests() {
        let spec = &request.specifier;
        exact.insert(Lockfile::key(
            spec.dataset_type(),
            &spec.id(),
            request.format().as_deref(),
        ));
        if let DatasetSpecifier::Doi(doi) = spec {
            // datasets hydrated from a DOI are wanted as long as the DOI is
            let path = store.project_doi_resolution_path(doi);
            if let Ok(content) = std::fs::read_to_string(path.as_std_path())
                && let Ok(value) = serde_json::from_str::<Value>(&content)
                && let Some(targets) = value.get("resolved_targets").and_then(|v| v.as_array())
            {
                for t in targets {
                    if let (Some(dt), Some(id)) = (
                        t.get("dataset_type").and_then(|v| v.as_str()),
                        t.get("id").and_then(|v| v.as_str()),
                    ) {
                        doi_targets.insert(Lockfile::key(dt, id, None));
                    }
                }
            }
        }
    }
    (exact, doi_targets)
}
