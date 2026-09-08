use std::fs;
use std::io::{self, BufRead, BufReader};
use std::path::Path;

use zip::ZipArchive;

use crate::error::KiraError;
use crate::utils::md5_file;

pub fn extract_zip(zip_path: &Path, target_dir: &Path) -> Result<(), KiraError> {
    let file = fs::File::open(zip_path)
        .map_err(|err| KiraError::Filesystem(format!("open zip {}: {err}", zip_path.display())))?;
    let mut archive =
        ZipArchive::new(file).map_err(|err| KiraError::Filesystem(err.to_string()))?;

    for i in 0..archive.len() {
        let mut entry = archive
            .by_index(i)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let entry_path = match entry.enclosed_name() {
            Some(path) => target_dir.join(path),
            None => {
                return Err(KiraError::Filesystem(
                    "zip entry path traversal detected".to_string(),
                ));
            }
        };

        if entry.is_dir() {
            fs::create_dir_all(&entry_path)
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
            continue;
        }

        if let Some(parent) = entry_path.parent() {
            fs::create_dir_all(parent).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        let mut outfile =
            fs::File::create(&entry_path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        io::copy(&mut entry, &mut outfile).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    Ok(())
}

pub fn validate_zip(zip_path: &Path) -> Result<(), KiraError> {
    let file = fs::File::open(zip_path)
        .map_err(|err| KiraError::Filesystem(format!("open zip {}: {err}", zip_path.display())))?;
    let mut archive =
        ZipArchive::new(file).map_err(|err| KiraError::Filesystem(err.to_string()))?;

    for i in 0..archive.len() {
        let mut entry = archive
            .by_index(i)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if entry.is_dir() {
            continue;
        }
        io::copy(&mut entry, &mut io::sink())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub struct Md5Report {
    pub verified: usize,
    pub skipped: usize,
}

/// Verifies files listed in a `md5sum.txt` (`<md5>  <relative path>` per line,
/// as shipped inside NCBI Datasets archives) against `root`.
pub fn verify_md5sum_file(root: &Path, md5sum_path: &Path) -> Result<Md5Report, KiraError> {
    let file = fs::File::open(md5sum_path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let reader = BufReader::new(file);
    let mut report = Md5Report::default();
    for line in reader.lines() {
        let line = line.map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((digest, rel)) = trimmed.split_once(char::is_whitespace) else {
            continue;
        };
        let rel = rel.trim().trim_start_matches('*');
        let target = root.join(rel);
        if !target.is_file() {
            report.skipped += 1;
            continue;
        }
        let actual = md5_file(&target)?;
        if !actual.eq_ignore_ascii_case(digest.trim()) {
            return Err(KiraError::Integrity(format!(
                "{}: md5 mismatch (expected {}, got {actual})",
                target.display(),
                digest.trim()
            )));
        }
        report.verified += 1;
    }
    Ok(report)
}

/// Finds a `md5sum.txt` anywhere under `root` (NCBI Datasets puts it at the
/// archive root) and verifies it when present.
pub fn verify_embedded_md5sums(root: &Path) -> Result<Option<Md5Report>, KiraError> {
    use walkdir::WalkDir;
    let found = WalkDir::new(root)
        .max_depth(3)
        .into_iter()
        .filter_map(|e| e.ok())
        .find(|e| e.file_type().is_file() && e.file_name() == "md5sum.txt")
        .map(|e| e.into_path());
    match found {
        Some(path) => {
            let base = path.parent().unwrap_or(root);
            Ok(Some(verify_md5sum_file(base, &path)?))
        }
        None => Ok(None),
    }
}
