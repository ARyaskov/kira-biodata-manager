use std::collections::BTreeMap;
use std::path::Path;

use camino::Utf8Path;
use serde::{Deserialize, Serialize};

use crate::error::KiraError;
use crate::store::Store;

pub const LOCKFILE_NAME: &str = "kira-bm.lock";
pub const LOCKFILE_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lockfile {
    pub schema_version: u32,
    pub generator: String,
    #[serde(default)]
    pub entries: BTreeMap<String, LockEntry>,
}

impl Default for Lockfile {
    fn default() -> Self {
        Self {
            schema_version: LOCKFILE_VERSION,
            generator: format!("kira-bm/{}", env!("CARGO_PKG_VERSION")),
            entries: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockEntry {
    pub dataset_type: String,
    pub id: String,
    pub source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release: Option<String>,
    pub kind: LockKind,
    pub algorithm: String,
    pub digest: String,
    pub resolved_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    pub recorded_at: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_urls: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LockKind {
    File,
    Directory,
}

impl Lockfile {
    pub fn key(dataset_type: &str, id: &str) -> String {
        format!("{dataset_type}:{id}")
    }

    pub fn load(path: &Path) -> Result<Self, KiraError> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let content =
            std::fs::read_to_string(path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        serde_json::from_str(&content).map_err(|err| KiraError::ConfigParse(err.to_string()))
    }

    pub fn save(&self, path: &Path) -> Result<(), KiraError> {
        let utf8 = camino::Utf8Path::from_path(path)
            .ok_or_else(|| KiraError::Filesystem("non-utf8 lockfile path".to_string()))?;
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Store::write_bytes_atomic(utf8, &bytes)
    }

    pub fn upsert(&mut self, entry: LockEntry) {
        let key = Self::key(&entry.dataset_type, &entry.id);
        self.entries.insert(key, entry);
    }

    pub fn remove(&mut self, dataset_type: &str, id: &str) {
        self.entries.remove(&Self::key(dataset_type, id));
    }

    pub fn project_path(project_root: &Utf8Path) -> std::path::PathBuf {
        project_root
            .as_std_path()
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."))
            .join(LOCKFILE_NAME)
    }
}

pub fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339()
}
