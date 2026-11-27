use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use camino::{Utf8Path, Utf8PathBuf};
use directories::BaseDirs;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tempfile::Builder;
use walkdir::WalkDir;

use crate::domain::{Doi, GenomeAccession, GeoSeriesAccession, ProteinFormat, ProteinId};
use crate::domain::{SrrId, UniprotId};
use crate::error::KiraError;
use crate::utils::encode_component;

/// Marker file kept inside cached dataset directories; its mtime is the
/// "last used" timestamp for `kira-bm gc`.
pub const LAST_USED_MARKER: &str = ".kira-last-used";

#[derive(Debug, Clone)]
pub struct Store {
    project_root: Utf8PathBuf,
    cache_root: Utf8PathBuf,
}

/// How dataset files are shared between the global cache and project stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkMode {
    /// Use copy-on-write when available, or copy the bytes.
    Auto,
    /// Hard-link when both sides are on the same filesystem, copy otherwise.
    Hardlink,
    /// Always copy.
    Copy,
}

impl LinkMode {
    /// `KIRA_BM_LINK_MODE=auto|copy|hardlink` (default: auto).
    pub fn from_env() -> Self {
        match std::env::var("KIRA_BM_LINK_MODE")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "copy" => LinkMode::Copy,
            "hardlink" => LinkMode::Hardlink,
            _ => LinkMode::Auto,
        }
    }
}

/// Exclusive advisory lock (released on drop).
pub struct StoreLock {
    _file: fs::File,
}

impl Store {
    pub fn new() -> Result<Self, KiraError> {
        let cwd = std::env::current_dir().map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let project_root = Utf8PathBuf::from_path_buf(cwd.join(".kira-bm"))
            .map_err(|_| KiraError::Filesystem("invalid project path".to_string()))?;
        let cache_root = Self::default_cache_root()?;
        Ok(Self {
            project_root,
            cache_root,
        })
    }

    /// Cache location: `KIRA_BM_CACHE_DIR`, else `$XDG_CACHE_HOME/kira-biodata-manager`,
    /// else `~/.cache/kira-biodata-manager`.
    pub fn default_cache_root() -> Result<Utf8PathBuf, KiraError> {
        if let Ok(dir) = std::env::var("KIRA_BM_CACHE_DIR")
            && !dir.trim().is_empty()
        {
            return Utf8PathBuf::from_path_buf(PathBuf::from(dir.trim()))
                .map_err(|_| KiraError::Filesystem("non-utf8 KIRA_BM_CACHE_DIR".to_string()));
        }
        if let Ok(xdg) = std::env::var("XDG_CACHE_HOME")
            && !xdg.trim().is_empty()
        {
            return Utf8PathBuf::from_path_buf(
                PathBuf::from(xdg.trim()).join("kira-biodata-manager"),
            )
            .map_err(|_| KiraError::Filesystem("non-utf8 XDG_CACHE_HOME".to_string()));
        }
        BaseDirs::new()
            .and_then(|dirs| {
                Utf8PathBuf::from_path_buf(
                    dirs.home_dir().join(".cache").join("kira-biodata-manager"),
                )
                .ok()
            })
            .ok_or_else(|| KiraError::Filesystem("unable to resolve cache directory".to_string()))
    }

    pub fn new_with_paths(project_root: Utf8PathBuf, cache_root: Utf8PathBuf) -> Self {
        Self {
            project_root,
            cache_root,
        }
    }

    pub fn project_root(&self) -> &Utf8Path {
        &self.project_root
    }

    /// Directory containing `.kira-bm/`, `kira-bm.json` and `kira-bm.lock`.
    pub fn project_dir(&self) -> &Utf8Path {
        self.project_root
            .parent()
            .unwrap_or_else(|| Utf8Path::new("."))
    }

    pub fn cache_root(&self) -> &Utf8Path {
        &self.cache_root
    }

    // ----- dataset locations -------------------------------------------------

    pub fn project_protein_dir(&self, id: &ProteinId) -> Utf8PathBuf {
        self.project_root.join("proteins").join(id.as_str())
    }

    pub fn cache_protein_dir(&self, id: &ProteinId) -> Utf8PathBuf {
        self.cache_root.join("proteins").join(id.as_str())
    }

    pub fn project_protein_path(&self, id: &ProteinId, format: ProteinFormat) -> Utf8PathBuf {
        self.project_protein_dir(id)
            .join(format!("{id}.{}", protein_ext(format)))
    }

    pub fn cache_protein_path(&self, id: &ProteinId, format: ProteinFormat) -> Utf8PathBuf {
        self.cache_protein_dir(id)
            .join(format!("{id}.{}", protein_ext(format)))
    }

    pub fn project_genome_dir(&self, acc: &GenomeAccession) -> Utf8PathBuf {
        self.project_root.join("genomes").join(acc.as_str())
    }

    pub fn cache_genome_dir(&self, acc: &GenomeAccession) -> Utf8PathBuf {
        self.cache_root.join("genomes").join(acc.as_str())
    }

    pub fn project_srr_dir(&self, id: &SrrId) -> Utf8PathBuf {
        self.project_root.join("srr").join(id.as_str())
    }

    pub fn cache_srr_dir(&self, id: &SrrId) -> Utf8PathBuf {
        self.cache_root.join("srr").join(id.as_str())
    }

    pub fn project_uniprot_dir(&self, id: &UniprotId) -> Utf8PathBuf {
        self.project_root.join("uniprot").join(id.as_str())
    }

    pub fn cache_uniprot_dir(&self, id: &UniprotId) -> Utf8PathBuf {
        self.cache_root.join("uniprot").join(id.as_str())
    }

    pub fn project_doi_dir(&self, doi: &Doi) -> Utf8PathBuf {
        self.project_root
            .join("doi")
            .join(encode_component(doi.as_str()))
    }

    pub fn project_expression_dir(&self, acc: &GeoSeriesAccession) -> Utf8PathBuf {
        self.project_root.join("expression").join(acc.as_str())
    }

    pub fn cache_expression_dir(&self, acc: &GeoSeriesAccession) -> Utf8PathBuf {
        self.cache_root.join("expression").join(acc.as_str())
    }

    pub fn project_expression10x_dir(&self, acc: &GeoSeriesAccession) -> Utf8PathBuf {
        self.project_root.join("expression10x").join(acc.as_str())
    }

    pub fn cache_expression10x_dir(&self, acc: &GeoSeriesAccession) -> Utf8PathBuf {
        self.cache_root.join("expression10x").join(acc.as_str())
    }

    /// Knowledge bases (`go`, `go@2024-01-17`, `kegg`, `reactome`).
    pub fn project_kb_dir(&self, name: &str) -> Utf8PathBuf {
        self.project_root.join("knowledge").join(name)
    }

    pub fn cache_kb_dir(&self, name: &str) -> Utf8PathBuf {
        self.cache_root.join("knowledge").join(name)
    }

    pub fn project_alphafold_dir(&self, id: &UniprotId) -> Utf8PathBuf {
        self.project_root.join("alphafold").join(id.as_str())
    }

    pub fn cache_alphafold_dir(&self, id: &UniprotId) -> Utf8PathBuf {
        self.cache_root.join("alphafold").join(id.as_str())
    }

    pub fn project_ensembl_dir(&self, species: &str, release: u32) -> Utf8PathBuf {
        self.project_root
            .join("ensembl")
            .join(format!("{species}@{release}"))
    }

    pub fn cache_ensembl_dir(&self, species: &str, release: u32) -> Utf8PathBuf {
        self.cache_root
            .join("ensembl")
            .join(format!("{species}@{release}"))
    }

    pub fn project_pfam_dir(&self, pfam_id: &str) -> Utf8PathBuf {
        self.project_root.join("pfam").join(pfam_id)
    }

    pub fn cache_pfam_dir(&self, pfam_id: &str) -> Utf8PathBuf {
        self.cache_root.join("pfam").join(pfam_id)
    }

    pub fn project_doi_resolution_path(&self, doi: &Doi) -> Utf8PathBuf {
        self.project_doi_dir(doi).join("doi_resolution.json")
    }

    // ----- metadata index ---------------------------------------------------

    /// File name of the per-dataset metadata record. Datasets that exist in
    /// several formats (protein, srr) get one record per format.
    pub fn metadata_file_name(id: &str, format: Option<&str>) -> String {
        match format {
            Some(fmt) => format!("{}.{}.json", encode_component(id), fmt),
            None => format!("{}.json", encode_component(id)),
        }
    }

    pub fn project_metadata_path(&self, dataset_type: &str, id: &str) -> Utf8PathBuf {
        self.project_metadata_path_fmt(dataset_type, id, None)
    }

    pub fn project_metadata_path_fmt(
        &self,
        dataset_type: &str,
        id: &str,
        format: Option<&str>,
    ) -> Utf8PathBuf {
        Self::metadata_path_in(&self.project_root, dataset_type, id, format)
    }

    pub fn project_doi_metadata_path(&self, doi: &Doi) -> Utf8PathBuf {
        self.project_metadata_path("doi", doi.as_str())
    }

    pub fn cache_metadata_path(&self, dataset_type: &str, id: &str) -> Utf8PathBuf {
        self.cache_metadata_path_fmt(dataset_type, id, None)
    }

    pub fn cache_metadata_path_fmt(
        &self,
        dataset_type: &str,
        id: &str,
        format: Option<&str>,
    ) -> Utf8PathBuf {
        Self::metadata_path_in(&self.cache_root, dataset_type, id, format)
    }

    pub fn metadata_path_in(
        root: &Utf8Path,
        dataset_type: &str,
        id: &str,
        format: Option<&str>,
    ) -> Utf8PathBuf {
        root.join("metadata")
            .join(dataset_type)
            .join(Self::metadata_file_name(id, format))
    }

    /// Locates the metadata record for a dataset. With `format = None` any
    /// format-specific record is accepted (the format-less one is preferred).
    pub fn find_metadata(
        root: &Utf8Path,
        dataset_type: &str,
        id: &str,
        format: Option<&str>,
    ) -> Option<Metadata> {
        let exact = Self::metadata_path_in(root, dataset_type, id, format);
        if let Some(meta) = Self::read_metadata(root, &exact) {
            return Some(meta);
        }
        if format.is_some() {
            return None;
        }
        let dir = root.join("metadata").join(dataset_type);
        let prefix = format!("{}.", encode_component(id));
        let mut candidates: Vec<Utf8PathBuf> = fs::read_dir(dir.as_std_path())
            .ok()?
            .filter_map(|e| e.ok())
            .filter_map(|e| Utf8PathBuf::from_path_buf(e.path()).ok())
            .filter(|p| {
                p.file_name()
                    .is_some_and(|n| n.starts_with(&prefix) && n.ends_with(".json"))
            })
            .collect();
        candidates.sort();
        candidates
            .into_iter()
            .find_map(|p| Self::read_metadata(root, &p))
    }

    /// Reads a metadata record and resolves `resolved_path` against `root`.
    pub fn read_metadata(root: &Utf8Path, path: &Utf8Path) -> Option<Metadata> {
        let content = fs::read_to_string(path.as_std_path()).ok()?;
        let mut meta = serde_json::from_str::<Metadata>(&content).ok()?;
        meta.resolved_path = Self::resolve_in(root, &meta.resolved_path).to_string();
        Some(meta)
    }

    /// Path stored inside metadata/lock files: relative to `root` with `/`
    /// separators when the path lives under `root`, absolute otherwise.
    pub fn relativize(root: &Utf8Path, path: &Utf8Path) -> String {
        match path.strip_prefix(root) {
            Ok(rel) => rel.as_str().replace('\\', "/"),
            Err(_) => path.as_str().to_string(),
        }
    }

    /// Inverse of [`Store::relativize`].
    pub fn resolve_in(root: &Utf8Path, stored: &str) -> Utf8PathBuf {
        let candidate = Utf8Path::new(stored);
        if candidate.is_absolute() {
            return candidate.to_path_buf();
        }
        let mut out = root.to_path_buf();
        for part in stored.split('/').filter(|p| !p.is_empty() && *p != ".") {
            out.push(part);
        }
        out
    }

    pub fn ensure_project_root(&self) -> Result<(), KiraError> {
        fs::create_dir_all(self.project_root.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))
    }

    pub fn ensure_cache_root(&self) -> Result<(), KiraError> {
        fs::create_dir_all(self.cache_root.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))
    }

    pub fn project_exists(&self, path: &Utf8Path) -> bool {
        path.as_std_path().exists()
    }

    pub fn cache_exists(&self, path: &Utf8Path) -> bool {
        path.as_std_path().exists()
    }

    pub fn clear_project(&self) -> Result<(), KiraError> {
        let _guard = self.lock_project()?;
        if self.project_root.as_std_path().exists() {
            fs::remove_dir_all(self.project_root.as_std_path())
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        Ok(())
    }

    /// Removes stale `kira-bm-*` staging directories left behind by an
    /// interrupted run.
    pub fn cleanup_stale_temp(&self) {
        let Ok(entries) = fs::read_dir(self.project_root.as_std_path()) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("kira-bm-") || name.starts_with(".kira-bm-tmp-") {
                let path = entry.path();
                if path.is_dir() {
                    let _ = fs::remove_dir_all(&path);
                } else {
                    let _ = fs::remove_file(&path);
                }
            }
        }
    }

    // ----- locking -----------------------------------------------------------

    fn lock_file(path: &Path, shared: bool) -> Result<StoreLock, KiraError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        let file = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)
            .map_err(|err| KiraError::Filesystem(format!("lock {}: {err}", path.display())))?;
        let result = if shared {
            file.lock_shared()
        } else {
            file.lock()
        };
        result.map_err(|err| KiraError::Filesystem(format!("lock {}: {err}", path.display())))?;
        Ok(StoreLock { _file: file })
    }

    /// Serialises writers of the project store (lockfile, metadata).
    pub fn lock_project(&self) -> Result<StoreLock, KiraError> {
        let name = self.project_root.file_name().unwrap_or(".kira-bm");
        Self::lock_file(
            self.project_dir()
                .join(format!("{name}.guard"))
                .as_std_path(),
            false,
        )
    }

    /// Serialises concurrent fetches of the same dataset across processes
    /// sharing the global cache.
    pub fn lock_dataset(&self, dataset_type: &str, id: &str) -> Result<StoreLock, KiraError> {
        let name = format!("{dataset_type}-{}.lock", encode_component(id));
        Self::lock_file(
            &self.cache_root.as_std_path().join(".locks").join(name),
            false,
        )
    }

    pub(crate) fn lock_cache(&self, shared: bool) -> Result<StoreLock, KiraError> {
        Self::lock_file(
            &self.cache_root.as_std_path().join(".locks/cache.guard"),
            shared,
        )
    }

    /// Updates the "last used" marker of a cached dataset directory.
    pub fn touch_last_used(dir: &Path) {
        if !dir.is_dir() {
            return;
        }
        let marker = dir.join(LAST_USED_MARKER);
        let _ = fs::write(&marker, chrono::Utc::now().to_rfc3339().as_bytes());
    }

    // ----- writing -----------------------------------------------------------

    pub fn write_metadata(path: &Utf8Path, metadata: &Metadata) -> Result<(), KiraError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent.as_std_path())
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        let content =
            serde_json::to_vec(metadata).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        write_file_atomic(path.as_std_path(), &content)
    }

    pub fn write_bytes_atomic(path: &Utf8Path, content: &[u8]) -> Result<(), KiraError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent.as_std_path())
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        write_file_atomic(path.as_std_path(), content)
    }

    /// Hard-links `source` to `dest` when allowed and possible, copies otherwise.
    pub fn link_or_copy_file(source: &Path, dest: &Path) -> Result<(), KiraError> {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        if dest.exists() {
            fs::remove_file(dest).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        let mode = LinkMode::from_env();
        if mode == LinkMode::Hardlink && fs::hard_link(source, dest).is_ok() {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        if mode == LinkMode::Auto {
            let source_file =
                fs::File::open(source).map_err(|err| KiraError::Filesystem(err.to_string()))?;
            let dest_file =
                fs::File::create_new(dest).map_err(|err| KiraError::Filesystem(err.to_string()))?;
            if rustix::fs::ioctl_ficlone(&dest_file, &source_file).is_ok() {
                return source_file
                    .metadata()
                    .and_then(|m| dest_file.set_permissions(m.permissions()))
                    .map_err(|err| KiraError::Filesystem(err.to_string()));
            }
        }
        fs::copy(source, dest)
            .map(|_| ())
            .map_err(|err| KiraError::Filesystem(format!("copy {}: {err}", source.display())))
    }

    pub fn copy_dir_recursive(source: &Utf8Path, dest: &Utf8Path) -> Result<(), KiraError> {
        fs::create_dir_all(dest.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        for entry in WalkDir::new(source.as_std_path()) {
            let entry = entry.map_err(|err| KiraError::Filesystem(err.to_string()))?;
            let path = entry.path();
            let relative = path.strip_prefix(source.as_std_path()).unwrap();
            if relative.as_os_str().is_empty() {
                continue;
            }
            if entry.file_name() == LAST_USED_MARKER {
                continue;
            }
            let target = dest.as_std_path().join(relative);
            if entry.file_type().is_dir() {
                fs::create_dir_all(&target)
                    .map_err(|err| KiraError::Filesystem(err.to_string()))?;
            } else {
                Self::link_or_copy_file(path, &target)?;
            }
        }
        Ok(())
    }

    pub fn copy_dir_atomic(source: &Utf8Path, dest: &Utf8Path) -> Result<(), KiraError> {
        let parent = dest
            .parent()
            .ok_or_else(|| KiraError::Filesystem("invalid destination path".to_string()))?;
        fs::create_dir_all(parent.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let temp_dir = Builder::new()
            .prefix("kira-bm-copy")
            .tempdir_in(parent.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let temp_path = Utf8PathBuf::from_path_buf(temp_dir.path().to_path_buf())
            .map_err(|_| KiraError::Filesystem("invalid temp dir".to_string()))?;
        Self::copy_dir_recursive(source, &temp_path)?;
        atomic_rename_dir(temp_dir.path(), dest.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(())
    }

    pub fn copy_file_atomic(source: &Utf8Path, dest: &Utf8Path) -> Result<(), KiraError> {
        Self::replace_file(source.as_std_path(), dest.as_std_path())
    }

    fn replace_file(source: &Path, dest: &Path) -> Result<(), KiraError> {
        let parent = dest.parent().unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let staging = Builder::new()
            .prefix(".kira-bm-tmp-")
            .tempdir_in(parent)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let temp = staging.path().join("data");
        Self::link_or_copy_file(source, &temp)?;
        fs::rename(&temp, dest).map_err(|err| KiraError::Filesystem(err.to_string()))
    }

    /// Moves a file, falling back to copy+delete across filesystems.
    pub fn move_file(source: &Path, dest: &Path) -> Result<(), KiraError> {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        match fs::rename(source, dest) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == io::ErrorKind::CrossesDevices => {
                Self::replace_file(source, dest)?;
                fs::remove_file(source).map_err(|err| KiraError::Filesystem(err.to_string()))
            }
            Err(err) => Err(KiraError::Filesystem(err.to_string())),
        }
    }

    /// All metadata records under `root/metadata`, sorted by (type, id, format),
    /// with `resolved_path` made absolute.
    pub fn list_metadata(root: &Utf8Path) -> Result<Vec<Metadata>, KiraError> {
        let metadata_root = root.join("metadata");
        if !metadata_root.as_std_path().exists() {
            return Ok(Vec::new());
        }
        let json_paths: Vec<_> = WalkDir::new(metadata_root.as_std_path())
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|entry| {
                entry.file_type().is_file()
                    && entry.path().extension().is_some_and(|ext| ext == "json")
            })
            .filter_map(|entry| Utf8PathBuf::from_path_buf(entry.into_path()).ok())
            .collect();
        let mut entries: Vec<Metadata> = json_paths
            .par_iter()
            .filter_map(|path| Self::read_metadata(root, path))
            .collect();
        entries.sort_by(|a, b| {
            (&a.dataset_type, &a.id, &a.format).cmp(&(&b.dataset_type, &b.id, &b.format))
        });
        Ok(entries)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Metadata {
    pub source: String,
    pub dataset_type: String,
    pub id: String,
    pub format: Option<String>,
    pub downloaded_at: String,
    pub tool: String,
    /// Relative to the store root on disk; absolute after [`Store::read_metadata`].
    pub resolved_path: String,
    /// Request options that affect the content (e.g. genome `include`,
    /// resolved release of a knowledge base).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Value>,
}

pub fn atomic_rename_dir(from: &Path, to: &Path) -> io::Result<()> {
    if let Some(parent) = to.parent() {
        fs::create_dir_all(parent)?;
    }
    recover_directory_backup(to)?;
    if !to.exists() {
        return fs::rename(from, to);
    }
    let backup = backup_path(to);
    fs::rename(to, &backup)?;
    match fs::rename(from, to) {
        Ok(()) => {
            let _ = fs::remove_dir_all(&backup);
            Ok(())
        }
        Err(err) => {
            let _ = fs::rename(&backup, to);
            Err(err)
        }
    }
}

pub(crate) fn recover_directory_backup(target: &Path) -> io::Result<()> {
    let backup = backup_path(target);
    if backup.exists() {
        if target.exists() {
            fs::remove_dir_all(backup)?;
        } else {
            fs::rename(backup, target)?;
        }
    }
    Ok(())
}

fn backup_path(target: &Path) -> PathBuf {
    let parent = target.parent().unwrap_or_else(|| Path::new("."));
    let mut name = std::ffi::OsString::from(".kira-bak-");
    name.push(target.file_name().unwrap_or_default());
    parent.join(name)
}

fn write_file_atomic(path: &Path, content: &[u8]) -> Result<(), KiraError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".kira-bm-tmp-")
        .tempfile_in(parent)
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    {
        use std::io::Write;
        tmp.write_all(content)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        tmp.as_file()
            .sync_data()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    tmp.persist(path)
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    Ok(())
}

pub fn protein_ext(format: ProteinFormat) -> &'static str {
    match format {
        ProteinFormat::Cif => "cif",
        ProteinFormat::Pdb => "pdb",
        ProteinFormat::Bcif => "bcif",
    }
}
