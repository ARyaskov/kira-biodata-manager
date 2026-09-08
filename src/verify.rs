use camino::Utf8Path;
use rayon::prelude::*;
use serde::Serialize;

use crate::error::KiraError;
use crate::hashing::{sha256_dir, sha256_file};
use crate::lock::{LockEntry, LockKind, Lockfile};
use crate::store::Store;

#[derive(Debug, Clone, Serialize)]
pub struct VerifyReport {
    pub total: usize,
    pub verified: usize,
    pub mismatched: usize,
    pub missing: usize,
    pub items: Vec<VerifyItem>,
}

#[derive(Debug, Clone, Serialize)]
pub struct VerifyItem {
    pub dataset_type: String,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    pub status: VerifyStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum VerifyStatus {
    Ok,
    Mismatch,
    Missing,
}

pub fn verify_project(store: &Store) -> Result<VerifyReport, KiraError> {
    let lock_path = Lockfile::project_path(store.project_root());
    let lock = Lockfile::load(&lock_path)?;
    let entries: Vec<_> = lock.entries.values().cloned().collect();
    let project_root = store.project_root();

    let items: Vec<VerifyItem> = entries
        .par_iter()
        .map(|entry| verify_entry(project_root, entry))
        .collect();

    let mut verified = 0;
    let mut mismatched = 0;
    let mut missing = 0;
    for item in &items {
        match item.status {
            VerifyStatus::Ok => verified += 1,
            VerifyStatus::Mismatch => mismatched += 1,
            VerifyStatus::Missing => missing += 1,
        }
    }

    Ok(VerifyReport {
        total: items.len(),
        verified,
        mismatched,
        missing,
        items,
    })
}

fn verify_entry(project_root: &Utf8Path, entry: &LockEntry) -> VerifyItem {
    let target = Lockfile::resolve_entry_path(project_root, entry);
    let item = |status, message| VerifyItem {
        dataset_type: entry.dataset_type.clone(),
        id: entry.id.clone(),
        format: entry.format.clone(),
        status,
        message,
    };
    if !target.exists() {
        return item(
            VerifyStatus::Missing,
            Some(format!("path not found: {}", target.display())),
        );
    }
    let computed = match entry.kind {
        LockKind::File => sha256_file(&target),
        LockKind::Directory => sha256_dir(&target),
    };
    match computed {
        Ok(digest) if digest == entry.digest => item(VerifyStatus::Ok, None),
        Ok(digest) => item(
            VerifyStatus::Mismatch,
            Some(format!("expected {} got {}", entry.digest, digest)),
        ),
        Err(err) => item(VerifyStatus::Missing, Some(err.to_string())),
    }
}
