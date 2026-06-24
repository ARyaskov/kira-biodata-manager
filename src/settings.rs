use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use directories::BaseDirs;
use serde::{Deserialize, Serialize};

use crate::error::KiraError;

pub const SETTINGS_FILE: &str = "settings.toml";
pub const WORKSPACE_FILE: &str = "kira-bm.workspace.json";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Settings {
    #[serde(default)]
    pub mirrors: BTreeMap<String, String>,
    #[serde(default)]
    pub credentials: BTreeMap<String, String>,
}

impl Settings {
    pub fn default_path() -> Option<PathBuf> {
        BaseDirs::new().map(|d| {
            d.home_dir()
                .join(".config")
                .join("kira-bm")
                .join(SETTINGS_FILE)
        })
    }

    pub fn load() -> Result<Self, KiraError> {
        let Some(path) = Self::default_path() else {
            return Ok(Self::default());
        };
        Self::load_from(&path)
    }

    pub fn load_from(path: &Path) -> Result<Self, KiraError> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let content =
            std::fs::read_to_string(path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        toml::from_str(&content).map_err(|err| KiraError::ConfigParse(err.to_string()))
    }

    pub fn save(&self) -> Result<(), KiraError> {
        let Some(path) = Self::default_path() else {
            return Err(KiraError::Filesystem(
                "cannot resolve settings path".to_string(),
            ));
        };
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        let serialized =
            toml::to_string_pretty(self).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        std::fs::write(&path, serialized.as_bytes())
            .map_err(|err| KiraError::Filesystem(err.to_string()))
    }

    pub fn apply_mirror(&self, url: &str) -> String {
        for (from, to) in &self.mirrors {
            if let Some(rest) = url.strip_prefix(from.as_str()) {
                let trimmed = to.trim_end_matches('/');
                return format!("{trimmed}{rest}");
            }
        }
        url.to_string()
    }

    pub fn credential(&self, key: &str) -> Option<String> {
        self.credentials
            .get(key)
            .cloned()
            .or_else(|| std::env::var(key.to_ascii_uppercase().replace('-', "_")).ok())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Workspace {
    pub members: Vec<String>,
}

impl Workspace {
    pub fn load_from_dir(dir: &Path) -> Result<Option<Self>, KiraError> {
        let path = dir.join(WORKSPACE_FILE);
        if !path.exists() {
            return Ok(None);
        }
        let content =
            std::fs::read_to_string(&path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let ws: Workspace = serde_json::from_str(&content)
            .map_err(|err| KiraError::ConfigParse(err.to_string()))?;
        Ok(Some(ws))
    }

    pub fn member_dirs(&self, base: &Path) -> Vec<PathBuf> {
        self.members.iter().map(|m| base.join(m)).collect()
    }
}
