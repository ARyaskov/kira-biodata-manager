use kira_biodata_manager::lock::{LockEntry, LockKind, Lockfile};

#[test]
fn lockfile_roundtrip() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("kira-bm.lock");
    let mut lock = Lockfile::default();
    lock.upsert(LockEntry {
        dataset_type: "protein".to_string(),
        id: "1LYZ".to_string(),
        source: "rcsb".to_string(),
        format: Some("cif".to_string()),
        release: None,
        kind: LockKind::File,
        algorithm: "sha256".to_string(),
        digest: "deadbeef".to_string(),
        resolved_path: temp.path().join("1LYZ.cif").display().to_string(),
        size_bytes: Some(1234),
        recorded_at: "2024-01-01T00:00:00Z".to_string(),
        source_urls: Vec::new(),
        options: None,
    });
    lock.save(&path).unwrap();

    let loaded = Lockfile::load(&path).unwrap();
    assert_eq!(loaded.entries.len(), 1);
    let entry = &loaded.entries["protein:1LYZ:cif"];
    assert_eq!(entry.digest, "deadbeef");
}
