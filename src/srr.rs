use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Serialize;
use walkdir::WalkDir;

use crate::domain::SrrId;
use crate::error::KiraError;

#[derive(Debug, Clone, Serialize)]
pub struct ToolInfo {
    /// Kept for metadata compatibility; NCBI `datasets` has no SRA download
    /// command and is no longer used.
    pub datasets: Option<String>,
    pub sra_toolkit: Option<String>,
}

pub trait SrrClient: Send + Sync {
    /// Produces FASTQ files for a run in `destination_dir`. Paired runs yield
    /// `<run>_1.fastq` / `<run>_2.fastq` (plus an optional unpaired file);
    /// single-end runs yield `<run>.fastq`. `paired` is a hint only.
    fn download_fastq(
        &self,
        id: &SrrId,
        paired: bool,
        destination_dir: &Path,
    ) -> Result<Vec<PathBuf>, KiraError>;
    fn tool_info(&self) -> ToolInfo;
}

#[derive(Debug, Clone)]
pub enum SrrToolStatus {
    Ready,
    Missing { message: String },
}

#[derive(Clone, Default)]
pub struct SystemSrrClient {
    prefetch: Option<PathBuf>,
    fasterq_dump: Option<PathBuf>,
}

impl SystemSrrClient {
    pub fn new() -> Self {
        Self {
            prefetch: which::which("prefetch").ok(),
            fasterq_dump: which::which("fasterq-dump").ok(),
        }
    }

    pub fn tool_status(&self) -> SrrToolStatus {
        let mut missing = Vec::new();
        if self.prefetch.is_none() {
            missing.push("prefetch (SRA Toolkit)");
        }
        if self.fasterq_dump.is_none() {
            missing.push("fasterq-dump (SRA Toolkit)");
        }
        if missing.is_empty() {
            SrrToolStatus::Ready
        } else {
            SrrToolStatus::Missing {
                message: format!("missing {}", missing.join(", ")),
            }
        }
    }

    fn require_fasterq(&self) -> Result<&PathBuf, KiraError> {
        self.fasterq_dump
            .as_ref()
            .ok_or_else(|| KiraError::MissingTool("fasterq-dump".to_string()))
    }

    fn run_cmd(
        &self,
        program: &Path,
        args: &[String],
        cwd: Option<&Path>,
    ) -> Result<(), KiraError> {
        let mut cmd = Command::new(program);
        cmd.args(args);
        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }
        let output = cmd
            .output()
            .map_err(|err| KiraError::SrrConversion(format!("{}: {err}", program.display())))?;
        if output.status.success() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let message = if stderr.is_empty() {
            format!("command failed: {}", program.display())
        } else {
            stderr
        };
        Err(KiraError::SrrConversion(message))
    }

    fn prefetch_download(&self, id: &SrrId, out_dir: &Path) -> Result<PathBuf, KiraError> {
        let prefetch = self
            .prefetch
            .as_ref()
            .ok_or_else(|| KiraError::MissingTool("prefetch".to_string()))?;
        let args = vec![
            id.as_str().to_string(),
            "--output-directory".to_string(),
            out_dir.to_string_lossy().to_string(),
            "--max-size".to_string(),
            "u".to_string(),
        ];
        self.run_cmd(prefetch.as_path(), &args, None)?;
        find_first_ext(out_dir, "sra")
            .or_else(|| find_first_ext(out_dir, "sralite"))
            .ok_or_else(|| {
                KiraError::Filesystem("prefetch did not produce an .sra file".to_string())
            })
    }

    /// Runs `fasterq-dump --split-3`: paired runs give `_1`/`_2` files plus an
    /// optional file with unpaired mates, single-end runs give one file.
    fn fasterq_dump(&self, sra_path: &Path, out_dir: &Path) -> Result<Vec<PathBuf>, KiraError> {
        let fasterq = self.require_fasterq()?;
        let threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .min(16);
        let temp_dir = out_dir.join("tmp");
        fs::create_dir_all(&temp_dir).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let args = vec![
            sra_path.to_string_lossy().to_string(),
            "--split-3".to_string(),
            "--outdir".to_string(),
            out_dir.to_string_lossy().to_string(),
            "--temp".to_string(),
            temp_dir.to_string_lossy().to_string(),
            "--threads".to_string(),
            threads.to_string(),
        ];
        self.run_cmd(fasterq.as_path(), &args, None)?;
        let _ = fs::remove_dir_all(&temp_dir);
        Ok(find_exts(out_dir, "fastq"))
    }
}

impl SrrClient for SystemSrrClient {
    fn download_fastq(
        &self,
        id: &SrrId,
        _paired: bool,
        destination_dir: &Path,
    ) -> Result<Vec<PathBuf>, KiraError> {
        fs::create_dir_all(destination_dir)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if let SrrToolStatus::Missing { message } = self.tool_status() {
            return Err(KiraError::MissingTool(format!(
                "{message}; run `kira-bm tools install-sra`"
            )));
        }
        let sra_dir = destination_dir.join("sra");
        let sra_path = self.prefetch_download(id, &sra_dir)?;
        let files = self.fasterq_dump(&sra_path, destination_dir)?;
        let _ = fs::remove_dir_all(&sra_dir);
        Ok(files)
    }

    fn tool_info(&self) -> ToolInfo {
        ToolInfo {
            datasets: None,
            sra_toolkit: self
                .fasterq_dump
                .as_ref()
                .and_then(|path| tool_version(path, &["--version"])),
        }
    }
}

fn tool_version(path: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new(path).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if stdout.is_empty() {
        None
    } else {
        Some(stdout)
    }
}

fn find_first_ext(root: &Path, ext: &str) -> Option<PathBuf> {
    WalkDir::new(root)
        .into_iter()
        .filter_map(|e| e.ok())
        .find(|entry| {
            entry.file_type().is_file()
                && entry
                    .path()
                    .extension()
                    .and_then(|v| v.to_str())
                    .is_some_and(|v| v.eq_ignore_ascii_case(ext))
        })
        .map(|entry| entry.into_path())
}

fn find_exts(root: &Path, ext: &str) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = WalkDir::new(root)
        .max_depth(1)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|entry| {
            entry.file_type().is_file()
                && entry
                    .path()
                    .extension()
                    .and_then(|v| v.to_str())
                    .is_some_and(|v| v.eq_ignore_ascii_case(ext))
        })
        .map(|entry| entry.into_path())
        .collect();
    out.sort();
    out
}

/// Classification of FASTQ files produced for one run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FastqLayout {
    pub read1: Option<PathBuf>,
    pub read2: Option<PathBuf>,
    pub single: Option<PathBuf>,
    /// Unpaired mates emitted by `--split-3` (or ENA) alongside `_1`/`_2`.
    pub unpaired: Option<PathBuf>,
}

impl FastqLayout {
    pub fn is_paired(&self) -> bool {
        self.read1.is_some() && self.read2.is_some()
    }
}

/// Strips `.fastq`, `.fq`, `.gz` layers from a file name.
fn fastq_stem(name: &str) -> &str {
    let mut stem = name;
    for suffix in [".gz", ".fastq", ".fq", ".gz"] {
        if let Some(s) = stem.strip_suffix(suffix) {
            stem = s;
        }
    }
    stem
}

/// Rejects layouts that the single-pair output format cannot represent.
pub(crate) fn checked_fastq_layout(files: &[PathBuf]) -> Result<FastqLayout, KiraError> {
    let layout = classify_fastq(files);
    let outputs = if layout.is_paired() {
        2 + usize::from(layout.unpaired.is_some())
    } else {
        usize::from(layout.single.is_some())
    };
    if outputs == 0 || outputs != files.len() {
        return Err(KiraError::SrrConversion(format!(
            "cannot represent all {} FASTQ files as a single run layout",
            files.len()
        )));
    }
    if layout.is_paired() {
        let pair_prefix = |path: &Path| -> Option<String> {
            let stem = fastq_stem(path.file_name()?.to_str()?);
            Some(stem.rsplit_once('_')?.0.to_owned())
        };
        if pair_prefix(layout.read1.as_ref().unwrap())
            != pair_prefix(layout.read2.as_ref().unwrap())
        {
            return Err(KiraError::SrrConversion(
                "FASTQ mates have different filename prefixes".to_string(),
            ));
        }
    }
    Ok(layout)
}

/// Sorts files into mate 1 / mate 2 / single / unpaired by the `_1`, `_2`
/// suffix convention shared by `fasterq-dump --split-3` and ENA.
pub fn classify_fastq(files: &[PathBuf]) -> FastqLayout {
    let mut layout = FastqLayout::default();
    let mut others: Vec<PathBuf> = Vec::new();
    for file in files {
        let Some(name) = file.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let stem = fastq_stem(name);
        if stem.ends_with("_1") || stem.ends_with("_R1") {
            layout.read1 = Some(file.clone());
        } else if stem.ends_with("_2") || stem.ends_with("_R2") {
            layout.read2 = Some(file.clone());
        } else {
            others.push(file.clone());
        }
    }
    others.sort();
    if layout.is_paired() {
        layout.unpaired = others.into_iter().next();
    } else {
        // Not a proper pair: treat the first remaining (or lone mate) file as single-end.
        layout.single = others
            .into_iter()
            .next()
            .or_else(|| layout.read1.take())
            .or_else(|| layout.read2.take());
    }
    layout
}

#[cfg(test)]
mod layout_tests {
    use super::*;

    #[test]
    fn rejects_more_files_than_the_normalized_layout_can_hold() {
        let files = ["lane1_1.fq", "lane1_2.fq", "lane2_1.fq", "lane2_2.fq"].map(PathBuf::from);
        assert!(checked_fastq_layout(&files).is_err());
        let mismatched = ["lane1_1.fq", "lane2_2.fq"].map(PathBuf::from);
        assert!(checked_fastq_layout(&mismatched).is_err());
        let split3 = ["run_1.fq", "run_2.fq", "run.fq"].map(PathBuf::from);
        assert!(checked_fastq_layout(&split3).unwrap().is_paired());
    }
}
