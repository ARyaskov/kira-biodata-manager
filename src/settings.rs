use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use directories::BaseDirs;
use serde::{Deserialize, Serialize};

use crate::error::KiraError;

pub const SETTINGS_FILE: &str = "settings.toml";

/// User-level settings (`~/.config/kira-bm/settings.toml`).
///
/// `mirrors` maps a URL prefix to a replacement prefix and is applied to every
/// download performed through [`crate::utils::download_file`], which lets HPC
/// sites point kira-bm at a local mirror of NCBI/Ensembl/ENA.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Settings {
    #[serde(default)]
    pub mirrors: BTreeMap<String, String>,
}

static GLOBAL: LazyLock<Settings> = LazyLock::new(|| Settings::load().unwrap_or_default());

impl Settings {
    /// Settings loaded once per process (used by the download layer).
    pub fn global() -> &'static Settings {
        &GLOBAL
    }

    pub fn default_path() -> Option<PathBuf> {
        if let Ok(dir) = std::env::var("KIRA_BM_CONFIG_DIR")
            && !dir.trim().is_empty()
        {
            return Some(PathBuf::from(dir).join(SETTINGS_FILE));
        }
        if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
            && !xdg.trim().is_empty()
        {
            return Some(PathBuf::from(xdg).join("kira-bm").join(SETTINGS_FILE));
        }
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
                let rest = rest.trim_start_matches('/');
                return format!("{trimmed}/{rest}");
            }
        }
        url.to_string()
    }
}
