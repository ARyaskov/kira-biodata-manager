use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

use sha2::{Digest, Sha256};

use crate::error::KiraError;

const HASH_BUF: usize = 64 * 1024;

pub fn sha256_file(path: &Path) -> Result<String, KiraError> {
    let file = File::open(path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut reader = BufReader::with_capacity(HASH_BUF, file);
    let mut hasher = Sha256::new();
    let mut buf = [0u8; HASH_BUF];
    loop {
        let n = reader
            .read(&mut buf)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

pub fn sha256_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

pub fn sha256_dir(root: &Path) -> Result<String, KiraError> {
    use walkdir::WalkDir;
    let mut files: Vec<_> = WalkDir::new(root)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .collect();
    files.sort_by(|a, b| a.path().cmp(b.path()));
    let mut hasher = Sha256::new();
    for entry in files {
        let rel = entry
            .path()
            .strip_prefix(root)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let rel_str = rel.to_string_lossy().replace('\\', "/");
        hasher.update(rel_str.as_bytes());
        hasher.update(b"\0");
        let file_hash = sha256_file(entry.path())?;
        hasher.update(file_hash.as_bytes());
        hasher.update(b"\n");
    }
    Ok(hex::encode(hasher.finalize()))
}
