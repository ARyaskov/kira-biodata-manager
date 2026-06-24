use std::fs;
use std::io;
use std::path::Path;

use camino::{Utf8Path, Utf8PathBuf};
use directories::BaseDirs;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use tempfile::Builder;
use walkdir::WalkDir;

use crate::domain::{Doi, GenomeAccession, GeoSeriesAccession, ProteinFormat, ProteinId};
use crate::domain::{SrrId, UniprotId};
use crate::error::KiraError;
use crate::utils::encode_component;

#[derive(Debug, Clone)]
pub struct Store {
    project_root: Utf8PathBuf,
    cache_root: Utf8PathBuf,
}

impl Store {
    pub fn new() -> Result<Self, KiraError> {
        let cwd = std::env::current_dir().map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let project_root = Utf8PathBuf::from_path_buf(cwd.join(".kira-bm"))
            .map_err(|_| KiraError::Filesystem("invalid project path".to_string()))?;

        let cache_root = BaseDirs::new()
            .and_then(|dirs| {
                Utf8PathBuf::from_path_buf(
                    dirs.home_dir().join(".cache").join("kira-biodata-manager"),
                )
                .ok()
            })
            .ok_or_else(|| {
                KiraError::Filesystem("unable to resolve cache directory".to_string())
            })?;

        Ok(Self {
            project_root,
            cache_root,
        })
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

    pub fn cache_root(&self) -> &Utf8Path {
        &self.cache_root
    }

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

    pub fn project_kb_dir(&self, name: &str) -> Utf8PathBuf {
        self.project_root.join("metadata").join(name)
    }

    pub fn cache_kb_dir(&self, name: &str) -> Utf8PathBuf {
        self.cache_root.join("metadata").join(name)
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

    pub fn project_metadata_path(&self, dataset_type: &str, id: &str) -> Utf8PathBuf {
        self.project_root
            .join("metadata")
            .join(dataset_type)
            .join(format!("{id}.json"))
    }

    pub fn project_doi_metadata_path(&self, doi: &Doi) -> Utf8PathBuf {
        self.project_root
            .join("metadata")
            .join("doi")
            .join(format!("{}.json", encode_component(doi.as_str())))
    }

    pub fn cache_metadata_path(&self, dataset_type: &str, id: &str) -> Utf8PathBuf {
        self.cache_root
            .join("metadata")
            .join(dataset_type)
            .join(format!("{id}.json"))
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
        if self.project_root.as_std_path().exists() {
            fs::remove_dir_all(self.project_root.as_std_path())
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        Ok(())
    }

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

    pub fn copy_dir_recursive(source: &Utf8Path, dest: &Utf8Path) -> Result<(), KiraError> {
        fs::create_dir_all(dest.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        for entry in WalkDir::new(source.as_std_path())
            .into_iter()
            .filter_map(|e| e.ok())
        {
            let path = entry.path();
            let relative = path.strip_prefix(source.as_std_path()).unwrap();
            if relative.as_os_str().is_empty() {
                continue;
            }
            let target = dest.as_std_path().join(relative);
            if entry.file_type().is_dir() {
                fs::create_dir_all(&target)
                    .map_err(|err| KiraError::Filesystem(err.to_string()))?;
            } else {
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent)
                        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
                }
                fs::copy(path, &target).map_err(|err| KiraError::Filesystem(err.to_string()))?;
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
        let kept = temp_dir.keep();
        atomic_rename_dir(kept.as_path(), dest.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(())
    }

    pub fn copy_file_atomic(source: &Utf8Path, dest: &Utf8Path) -> Result<(), KiraError> {
        let parent = dest
            .parent()
            .ok_or_else(|| KiraError::Filesystem("invalid destination path".to_string()))?;
        fs::create_dir_all(parent.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let temp = tempfile::Builder::new()
            .prefix("kira-bm-file")
            .tempfile_in(parent.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        fs::copy(source.as_std_path(), temp.path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        temp.persist(dest.as_std_path())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(())
    }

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
            .map(|entry| entry.into_path())
            .collect();
        let entries: Vec<Metadata> = json_paths
            .par_iter()
            .filter_map(|path| {
                let content = fs::read_to_string(path).ok()?;
                serde_json::from_str::<Metadata>(&content).ok()
            })
            .collect();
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
    pub resolved_path: String,
}

pub fn atomic_rename_dir(from: &Path, to: &Path) -> io::Result<()> {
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

fn backup_path(target: &Path) -> std::path::PathBuf {
    let parent = target.parent().unwrap_or_else(|| Path::new("."));
    let file_name = target
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "_kira_target".to_string());
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    parent.join(format!(".{file_name}.kira-bak.{pid}.{nanos}"))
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

fn protein_ext(format: ProteinFormat) -> &'static str {
    match format {
        ProteinFormat::Cif => "cif",
        ProteinFormat::Pdb => "pdb",
        ProteinFormat::Bcif => "bcif",
    }
}
