//! Directory bundles for transferring locked data into a disconnected cache.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use camino::Utf8PathBuf;
use serde::Serialize;
use walkdir::WalkDir;

use crate::error::KiraError;
use crate::lock::{LOCKFILE_NAME, LockEntry, Lockfile};
use crate::store::{Metadata, Store};

const ARTIFACTS: &str = "artifacts";

#[derive(Serialize)]
pub struct BundleReport {
    pub artifacts: usize,
    pub lockfile: PathBuf,
}

/// Export selected lock keys, or the entire lockfile when the selection is empty.
pub fn export(store: &Store, output: &Path, keys: &[String]) -> Result<BundleReport, KiraError> {
    let _guard = store.lock_project()?;
    let mut lock = Lockfile::load_required(&Lockfile::project_path(store.project_root()))?;
    for key in keys {
        if !lock.entries.contains_key(key) {
            return Err(KiraError::DatasetNotFound(key.clone()));
        }
    }
    if !keys.is_empty() {
        let selected: BTreeSet<&str> = keys.iter().map(String::as_str).collect();
        lock.entries
            .retain(|key, _| selected.contains(key.as_str()));
    }
    let root_name = store.project_root().file_name().unwrap_or(".kira-bm");
    let items = bundle_entries(&lock, root_name)?;
    if output.exists() {
        return Err(KiraError::Filesystem(format!(
            "bundle destination already exists: {}",
            output.display()
        )));
    }
    let parent = output
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    // Staging inside the project store could become part of a directory artifact
    // while it is being exported.
    let existing_parent = parent
        .ancestors()
        .find(|path| path.is_dir())
        .unwrap_or_else(|| Path::new("."));
    let source_root = fs::canonicalize(store.project_root()).map_err(filesystem)?;
    if fs::canonicalize(existing_parent)
        .map_err(filesystem)?
        .starts_with(source_root)
    {
        return Err(KiraError::Filesystem(
            "bundle destination must be outside the project store".into(),
        ));
    }
    fs::create_dir_all(parent).map_err(filesystem)?;
    let staging = tempfile::tempdir_in(parent).map_err(filesystem)?;
    for (relative, entry) in items {
        check_ancestors(store.project_root().as_std_path(), relative.as_std_path())?;
        let source = store.project_root().join(&relative);
        let destination = staging.path().join(ARTIFACTS).join(&relative);
        copy_artifact(source.as_std_path(), &destination)?;
        verify_digest(&destination, entry)?;
    }
    for entry in lock.entries.values_mut() {
        let relative = relative_path(entry, root_name)?;
        entry.resolved_path = format!(".kira-bm/{relative}");
    }
    lock.save(&staging.path().join(LOCKFILE_NAME))?;
    fs::rename(staging.path(), output).map_err(filesystem)?;
    Ok(report(output, &lock))
}

/// Verify a directory bundle, then install its entries into the shared cache.
pub fn import(store: &Store, bundle: &Path) -> Result<BundleReport, KiraError> {
    check_ancestors(bundle, Path::new(LOCKFILE_NAME))?;
    let lock = Lockfile::load_required(&bundle.join(LOCKFILE_NAME))?;
    let items = bundle_entries(&lock, ".kira-bm")?;
    let _guard = store.lock_cache(false)?;
    let staging = tempfile::tempdir_in(store.cache_root()).map_err(filesystem)?;
    for (relative, entry) in &items {
        let payload = Path::new(ARTIFACTS).join(relative);
        check_ancestors(bundle, &payload)?;
        let staged = staging.path().join(relative);
        copy_artifact(&bundle.join(&payload), &staged)?;
        verify_digest(&staged, entry)?;

        check_ancestors(store.cache_root().as_std_path(), relative.as_std_path())?;
        let target = store.cache_root().join(relative);
        if target.exists() {
            verify_digest(target.as_std_path(), entry)?;
        }
        let metadata =
            store.cache_metadata_path_fmt(&entry.dataset_type, &entry.id, entry.format.as_deref());
        let metadata_relative = metadata
            .strip_prefix(store.cache_root())
            .map_err(filesystem)?;
        check_ancestors(
            store.cache_root().as_std_path(),
            metadata_relative.as_std_path(),
        )?;
    }
    for (relative, entry) in items {
        let target = store.cache_root().join(&relative);
        if !target.exists() {
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent).map_err(filesystem)?;
            }
            fs::rename(staging.path().join(&relative), &target).map_err(filesystem)?;
        }
        let metadata = Metadata {
            dataset_type: entry.dataset_type.clone(),
            id: entry.id.clone(),
            format: entry.format.clone(),
            source: entry.source.clone(),
            downloaded_at: entry.recorded_at.clone(),
            tool: lock.generator.clone(),
            resolved_path: relative.to_string(),
            options: entry.options.clone(),
        };
        Store::write_metadata(
            &store.cache_metadata_path_fmt(&entry.dataset_type, &entry.id, entry.format.as_deref()),
            &metadata,
        )?;
    }
    Ok(report(bundle, &lock))
}

fn report(bundle: &Path, lock: &Lockfile) -> BundleReport {
    BundleReport {
        artifacts: lock.entries.len(),
        lockfile: bundle.join(LOCKFILE_NAME),
    }
}

fn bundle_entries<'a>(
    lock: &'a Lockfile,
    root_name: &str,
) -> Result<Vec<(Utf8PathBuf, &'a LockEntry)>, KiraError> {
    if lock.entries.is_empty() {
        return Err(KiraError::VerifyFailed("bundle has no artifacts".into()));
    }
    let mut paths = BTreeSet::new();
    let mut items = Vec::with_capacity(lock.entries.len());
    for (key, entry) in &lock.entries {
        if *key != Lockfile::key(&entry.dataset_type, &entry.id, entry.format.as_deref()) {
            return Err(KiraError::VerifyFailed(format!("invalid bundle key {key}")));
        }
        let relative = relative_path(entry, root_name)?;
        if !paths.insert(relative.clone()) {
            return Err(KiraError::VerifyFailed(format!(
                "duplicate bundle path {relative}"
            )));
        }
        items.push((relative, entry));
    }
    for path in &paths {
        if path
            .ancestors()
            .skip(1)
            .any(|parent| paths.contains(parent))
        {
            return Err(KiraError::VerifyFailed(format!(
                "overlapping bundle path {path}"
            )));
        }
    }
    Ok(items)
}

fn relative_path(entry: &LockEntry, root_name: &str) -> Result<Utf8PathBuf, KiraError> {
    let invalid = || KiraError::VerifyFailed(format!("invalid bundle path for {}", entry.id));
    let (root, relative) = entry.resolved_path.split_once('/').ok_or_else(invalid)?;
    let (category, _) = relative.split_once('/').ok_or_else(invalid)?;
    let expected_category = match entry.dataset_type.as_str() {
        "protein" => "proteins",
        "genome" => "genomes",
        "go" | "kegg" | "reactome" => "knowledge",
        "srr" | "uniprot" | "expression" | "expression10x" | "alphafold" | "pfam" | "ensembl"
        | "doi" => &entry.dataset_type,
        _ => return Err(invalid()),
    };
    if root != root_name
        || category != expected_category
        || relative.contains(['\\', ':'])
        || relative
            .split('/')
            .any(|part| part.is_empty() || part.starts_with('.'))
        || entry.format.as_ref().is_some_and(|format| {
            format.is_empty()
                || !format
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
    {
        return Err(invalid());
    }
    Ok(Utf8PathBuf::from(relative))
}

fn check_ancestors(root: &Path, relative: &Path) -> Result<(), KiraError> {
    for prefix in relative.ancestors() {
        let path = root.join(prefix);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(KiraError::Integrity(format!(
                    "symbolic link in bundle path: {}",
                    path.display()
                )));
            }
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(filesystem(err)),
        }
    }
    Ok(())
}

fn copy_artifact(source: &Path, destination: &Path) -> Result<(), KiraError> {
    for entry in WalkDir::new(source).follow_root_links(false) {
        let entry = entry.map_err(filesystem)?;
        let relative = entry.path().strip_prefix(source).map_err(filesystem)?;
        let target = if relative.as_os_str().is_empty() {
            destination.to_path_buf()
        } else {
            destination.join(relative)
        };
        if entry.file_type().is_dir() {
            fs::create_dir_all(&target).map_err(filesystem)?;
        } else if entry.file_type().is_file() {
            if entry.file_name() == crate::store::LAST_USED_MARKER {
                continue;
            }
            if let Some(parent) = target.parent() {
                fs::create_dir_all(parent).map_err(filesystem)?;
            }
            fs::copy(entry.path(), target).map_err(filesystem)?;
        } else {
            return Err(KiraError::Integrity(format!(
                "unsupported bundle entry {}",
                entry.path().display()
            )));
        }
    }
    Ok(())
}

fn verify_digest(path: &Path, entry: &LockEntry) -> Result<(), KiraError> {
    if crate::verify::artifact_digest(path, entry)? != entry.digest {
        return Err(KiraError::Integrity(format!(
            "locked SHA-256 mismatch for {} at {}",
            entry.id,
            path.display()
        )));
    }
    Ok(())
}

fn filesystem(err: impl std::fmt::Display) -> KiraError {
    KiraError::Filesystem(err.to_string())
}
