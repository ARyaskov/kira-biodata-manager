use std::path::Path;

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

    let items: Vec<VerifyItem> = entries.par_iter().map(verify_entry).collect();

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

fn verify_entry(entry: &LockEntry) -> VerifyItem {
    let target = resolve_target_path(entry);
    if !target.exists() {
        return VerifyItem {
            dataset_type: entry.dataset_type.clone(),
            id: entry.id.clone(),
            status: VerifyStatus::Missing,
            message: Some(format!("path not found: {}", target.display())),
        };
    }
    let computed = match entry.kind {
        LockKind::File => sha256_file(&target),
        LockKind::Directory => sha256_dir(&target),
    };
    match computed {
        Ok(digest) if digest == entry.digest => VerifyItem {
            dataset_type: entry.dataset_type.clone(),
            id: entry.id.clone(),
            status: VerifyStatus::Ok,
            message: None,
        },
        Ok(digest) => VerifyItem {
            dataset_type: entry.dataset_type.clone(),
            id: entry.id.clone(),
            status: VerifyStatus::Mismatch,
            message: Some(format!("expected {} got {}", entry.digest, digest)),
        },
        Err(err) => VerifyItem {
            dataset_type: entry.dataset_type.clone(),
            id: entry.id.clone(),
            status: VerifyStatus::Missing,
            message: Some(err.to_string()),
        },
    }
}

fn resolve_target_path(entry: &LockEntry) -> std::path::PathBuf {
    Path::new(&entry.resolved_path).to_path_buf()
}
