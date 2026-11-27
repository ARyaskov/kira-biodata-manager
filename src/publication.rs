//! Recovery records for project data whose metadata and lockfile are separate files.

use std::path::Path;

use camino::{Utf8Path, Utf8PathBuf};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::KiraError;
use crate::hashing::{sha256_dir, sha256_file};
use crate::lock::{LockEntry, LockKind, Lockfile, now_iso};
use crate::store::{Metadata, Store};

#[derive(Serialize, Deserialize)]
pub(crate) struct Publication {
    metadata: Metadata,
    entry: LockEntry,
    #[serde(skip)]
    record: Option<Utf8PathBuf>,
}

impl Publication {
    pub(crate) fn prepare(
        store: &Store,
        metadata: Metadata,
        candidate: &Utf8Path,
        destination: &Utf8Path,
    ) -> Result<Self, KiraError> {
        let path = candidate.as_std_path();
        let (kind, digest, size_bytes) = if path.is_dir() {
            (LockKind::Directory, sha256_dir(path)?, None)
        } else {
            (
                LockKind::File,
                sha256_file(path)?,
                std::fs::metadata(path).ok().map(|meta| meta.len()),
            )
        };
        let options = metadata.options.clone();
        let release = options
            .as_ref()
            .and_then(|data| data.get("release"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let source_urls = options
            .as_ref()
            .and_then(|opts| opts.get("source_urls"))
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        let entry = LockEntry {
            dataset_type: metadata.dataset_type.clone(),
            id: metadata.id.clone(),
            format: metadata.format.clone(),
            source: metadata.source.clone(),
            release,
            kind,
            algorithm: "sha256".into(),
            digest,
            size_bytes,
            resolved_path: Store::relativize(store.project_dir(), destination),
            recorded_at: now_iso(),
            source_urls,
            options,
        };
        let directory = directory(store);
        std::fs::create_dir_all(&directory).map_err(filesystem)?;
        let reservation = tempfile::Builder::new()
            .prefix("publication-")
            .tempfile_in(&directory)
            .map_err(filesystem)?;
        let record = Utf8PathBuf::from_path_buf(reservation.path().with_extension("json"))
            .map_err(|_| filesystem("non-UTF-8 publication path"))?;
        let publication = Self {
            metadata,
            entry,
            record: Some(record.clone()),
        };
        let data = serde_json::to_vec(&publication).map_err(filesystem)?;
        Store::write_bytes_atomic(&record, &data)?;
        Ok(publication)
    }

    pub(crate) fn commit(&self, store: &Store, lock: &mut Lockfile) -> Result<(), KiraError> {
        let entry = &self.entry;
        let metadata_path = store.project_metadata_path_fmt(
            &entry.dataset_type,
            &entry.id,
            entry.format.as_deref(),
        );
        Store::write_metadata(&metadata_path, &self.metadata)?;
        lock.upsert(entry.clone());
        Ok(())
    }

    pub(crate) fn clear(&self) -> Result<(), KiraError> {
        if let Some(record) = &self.record {
            std::fs::remove_file(record).map_err(filesystem)?;
        }
        Ok(())
    }
}

fn directory(store: &Store) -> Utf8PathBuf {
    store.project_root().join(".pending-publications")
}

pub(crate) fn recover(store: &Store, lock_path: &Path) -> Result<Lockfile, KiraError> {
    let mut lock = Lockfile::load(lock_path)?;
    let directory = directory(store);
    if !directory.exists() {
        return Ok(lock);
    }
    let mut records = Vec::new();
    for file in std::fs::read_dir(directory).map_err(filesystem)? {
        let path = file.map_err(filesystem)?.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let bytes = std::fs::read(&path).map_err(filesystem)?;
        let pending: Publication = serde_json::from_slice(&bytes).map_err(filesystem)?;
        records.push((path, pending));
    }
    records.sort_by(|(_, left), (_, right)| left.entry.recorded_at.cmp(&right.entry.recorded_at));
    let mut changed = false;
    for (_, pending) in &records {
        let target = Lockfile::resolve_entry_path(store.project_root(), &pending.entry);
        if !target
            .strip_prefix(store.project_root())
            .is_ok_and(|relative| {
                !relative.as_os_str().is_empty()
                    && relative
                        .components()
                        .all(|part| matches!(part, std::path::Component::Normal(_)))
            })
        {
            return Err(KiraError::Filesystem(
                "publication is outside the project store".into(),
            ));
        }
        if pending.entry.kind == LockKind::Directory {
            crate::store::recover_directory_backup(&target).map_err(filesystem)?;
        }
        if target.exists()
            && crate::verify::artifact_digest(&target, &pending.entry)? == pending.entry.digest
        {
            pending.commit(store, &mut lock)?;
            changed = true;
        }
    }
    if changed {
        lock.save(lock_path)?;
    }
    for (record, _) in records {
        std::fs::remove_file(record).map_err(filesystem)?;
    }
    Ok(lock)
}

fn filesystem(err: impl std::fmt::Display) -> KiraError {
    KiraError::Filesystem(err.to_string())
}
