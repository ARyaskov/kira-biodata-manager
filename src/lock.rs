use std::collections::BTreeMap;
use std::path::Path;

use camino::Utf8Path;
use serde::{Deserialize, Serialize};
use serde_json::Value;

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
    /// Upstream release/version when the provider exposes one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release: Option<String>,
    pub kind: LockKind,
    pub algorithm: String,
    pub digest: String,
    /// Relative to the project directory (the one containing `.kira-bm/`),
    /// with `/` separators.
    pub resolved_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    pub recorded_at: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_urls: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LockKind {
    File,
    Directory,
}

impl Lockfile {
    /// Lock key: `type:id`, or `type:id:format` for multi-format datasets.
    pub fn key(dataset_type: &str, id: &str, format: Option<&str>) -> String {
        match format {
            Some(fmt) => format!("{dataset_type}:{id}:{fmt}"),
            None => format!("{dataset_type}:{id}"),
        }
    }

    pub fn load(path: &Path) -> Result<Self, KiraError> {
        if !path.exists() {
            return Ok(Self::default());
        }
        Self::load_required(path)
    }

    pub fn load_required(path: &Path) -> Result<Self, KiraError> {
        let content = std::fs::read_to_string(path)
            .map_err(|err| KiraError::VerifyFailed(format!("{}: {err}", path.display())))?;
        let lock: Self = serde_json::from_str(&content)
            .map_err(|err| KiraError::ConfigParse(err.to_string()))?;
        if lock.schema_version != LOCKFILE_VERSION {
            return Err(KiraError::ConfigParse(format!(
                "unsupported lockfile schema version {}",
                lock.schema_version
            )));
        }
        Ok(lock)
    }

    pub fn save(&self, path: &Path) -> Result<(), KiraError> {
        let utf8 = camino::Utf8Path::from_path(path)
            .ok_or_else(|| KiraError::Filesystem("non-utf8 lockfile path".to_string()))?;
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Store::write_bytes_atomic(utf8, &bytes)
    }

    pub fn upsert(&mut self, entry: LockEntry) {
        let key = Self::key(&entry.dataset_type, &entry.id, entry.format.as_deref());
        self.entries.insert(key, entry);
    }

    pub fn get(&self, dataset_type: &str, id: &str, format: Option<&str>) -> Option<&LockEntry> {
        self.entries.get(&Self::key(dataset_type, id, format))
    }

    /// Removes every entry of a dataset regardless of format.
    pub fn remove(&mut self, dataset_type: &str, id: &str) {
        let exact = Self::key(dataset_type, id, None);
        let prefix = format!("{exact}:");
        self.entries
            .retain(|k, _| k != &exact && !k.starts_with(&prefix));
    }

    pub fn project_path(project_root: &Utf8Path) -> std::path::PathBuf {
        Self::project_dir(project_root).join(LOCKFILE_NAME)
    }

    /// Directory the lock paths are relative to.
    pub fn project_dir(project_root: &Utf8Path) -> std::path::PathBuf {
        project_root
            .as_std_path()
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."))
            .to_path_buf()
    }

    /// Absolute location of an entry.
    pub fn resolve_entry_path(project_root: &Utf8Path, entry: &LockEntry) -> std::path::PathBuf {
        let stored = Path::new(&entry.resolved_path);
        if stored.is_absolute() {
            return stored.to_path_buf();
        }
        let mut out = Self::project_dir(project_root);
        for part in entry
            .resolved_path
            .split('/')
            .filter(|p| !p.is_empty() && *p != ".")
        {
            out.push(part);
        }
        out
    }
}

pub fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339()
}
