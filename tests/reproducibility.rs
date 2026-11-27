use camino::Utf8PathBuf;

use kira_biodata_manager::hashing::sha256_dir;
use kira_biodata_manager::lock::{LockEntry, LockKind, Lockfile};
use kira_biodata_manager::store::{Metadata, Store};
use kira_biodata_manager::verify::{VerifyStatus, verify_project};

fn temp_store() -> (tempfile::TempDir, Store) {
    let temp = tempfile::tempdir().unwrap();
    let project_root =
        Utf8PathBuf::from_path_buf(temp.path().join("proj").join(".kira-bm")).unwrap();
    let cache_root = Utf8PathBuf::from_path_buf(temp.path().join("cache")).unwrap();
    let store = Store::new_with_paths(project_root, cache_root);
    store.ensure_project_root().unwrap();
    store.ensure_cache_root().unwrap();
    (temp, store)
}

#[test]
fn directory_digest_ignores_generated_metadata() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("d");
    std::fs::create_dir_all(root.join("metadata")).unwrap();
    std::fs::write(root.join("P69905.fasta"), b">x\nACGT\n").unwrap();
    std::fs::write(root.join("metadata.json"), b"{\"downloaded_at\":\"t1\"}").unwrap();
    std::fs::write(root.join(".kira-last-used"), b"t1").unwrap();
    let d1 = sha256_dir(&root).unwrap();
    std::fs::write(root.join("metadata.json"), b"{\"downloaded_at\":\"t2\"}").unwrap();
    std::fs::write(root.join(".kira-last-used"), b"t2").unwrap();
    assert_eq!(d1, sha256_dir(&root).unwrap());
    std::fs::write(root.join("P69905.fasta"), b">x\nACGA\n").unwrap();
    assert_ne!(d1, sha256_dir(&root).unwrap());
}

#[test]
fn lockfile_relative_paths_verify_after_moving_project() {
    let (temp, store) = temp_store();
    let dataset = store.project_root().join("uniprot").join("P69905");
    std::fs::create_dir_all(dataset.as_std_path()).unwrap();
    std::fs::write(dataset.join("P69905.fasta").as_std_path(), b">x\nACGT\n").unwrap();
    let digest = sha256_dir(dataset.as_std_path()).unwrap();

    let lock_path = Lockfile::project_path(store.project_root());
    let mut lock = Lockfile::default();
    lock.upsert(LockEntry {
        dataset_type: "uniprot".to_string(),
        id: "P69905".to_string(),
        source: "uniprot".to_string(),
        format: None,
        release: None,
        kind: LockKind::Directory,
        algorithm: "sha256".to_string(),
        digest,
        resolved_path: ".kira-bm/uniprot/P69905".to_string(),
        size_bytes: None,
        recorded_at: "2024-01-01T00:00:00Z".to_string(),
        source_urls: Vec::new(),
        options: None,
    });
    lock.save(&lock_path).unwrap();

    let report = verify_project(&store).unwrap();
    assert_eq!(report.verified, 1);

    // move the whole project elsewhere: relative paths still resolve
    let moved = temp.path().join("moved");
    std::fs::rename(temp.path().join("proj"), &moved).unwrap();
    let moved_store = Store::new_with_paths(
        Utf8PathBuf::from_path_buf(moved.join(".kira-bm")).unwrap(),
        store.cache_root().to_path_buf(),
    );
    let report = verify_project(&moved_store).unwrap();
    assert_eq!(report.verified, 1);
    assert_eq!(report.items[0].status, VerifyStatus::Ok);
}

#[test]
fn metadata_paths_are_relative_and_resolved_on_read() {
    let (_temp, store) = temp_store();
    let target = store.project_root().join("uniprot").join("P69905");
    let meta = Metadata {
        source: "uniprot".to_string(),
        dataset_type: "uniprot".to_string(),
        id: "P69905".to_string(),
        format: None,
        downloaded_at: "t".to_string(),
        tool: "kira-bm/test".to_string(),
        resolved_path: Store::relativize(store.project_root(), &target),
        options: None,
    };
    assert_eq!(meta.resolved_path, "uniprot/P69905");
    let path = store.project_metadata_path("uniprot", "P69905");
    Store::write_metadata(&path, &meta).unwrap();
    let listed = Store::list_metadata(store.project_root()).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].resolved_path, target.as_str());
    let found = Store::find_metadata(store.project_root(), "uniprot", "P69905", None).unwrap();
    assert_eq!(found.resolved_path, target.as_str());
}

#[test]
fn protein_metadata_is_keyed_by_format() {
    let (_temp, store) = temp_store();
    for fmt in ["cif", "pdb"] {
        let meta = Metadata {
            source: "rcsb".to_string(),
            dataset_type: "protein".to_string(),
            id: "1LYZ".to_string(),
            format: Some(fmt.to_string()),
            downloaded_at: "t".to_string(),
            tool: "kira-bm/test".to_string(),
            resolved_path: format!("proteins/1LYZ/1LYZ.{fmt}"),
            options: None,
        };
        Store::write_metadata(
            &store.project_metadata_path_fmt("protein", "1LYZ", Some(fmt)),
            &meta,
        )
        .unwrap();
    }
    assert_eq!(Store::list_metadata(store.project_root()).unwrap().len(), 2);
    let pdb = Store::find_metadata(store.project_root(), "protein", "1LYZ", Some("pdb")).unwrap();
    assert!(pdb.resolved_path.ends_with("1LYZ.pdb"));
    let any = Store::find_metadata(store.project_root(), "protein", "1LYZ", None).unwrap();
    assert!(any.resolved_path.ends_with("1LYZ.cif"));

    let mut lock = Lockfile::default();
    for fmt in ["cif", "pdb"] {
        lock.upsert(LockEntry {
            dataset_type: "protein".to_string(),
            id: "1LYZ".to_string(),
            source: "rcsb".to_string(),
            format: Some(fmt.to_string()),
            release: None,
            kind: LockKind::File,
            algorithm: "sha256".to_string(),
            digest: "d".to_string(),
            resolved_path: format!(".kira-bm/proteins/1LYZ/1LYZ.{fmt}"),
            size_bytes: None,
            recorded_at: "t".to_string(),
            source_urls: Vec::new(),
            options: None,
        });
    }
    assert_eq!(lock.entries.len(), 2);
    lock.remove("protein", "1LYZ");
    assert!(lock.entries.is_empty());
}

#[test]
fn hardlink_or_copy_between_cache_and_project() {
    let (_temp, store) = temp_store();
    let src = store
        .cache_root()
        .join("proteins")
        .join("1LYZ")
        .join("1LYZ.cif");
    std::fs::create_dir_all(src.parent().unwrap().as_std_path()).unwrap();
    std::fs::write(src.as_std_path(), b"data_1LYZ\n").unwrap();
    let dst = store
        .project_root()
        .join("proteins")
        .join("1LYZ")
        .join("1LYZ.cif");
    Store::copy_file_atomic(&src, &dst).unwrap();
    assert_eq!(std::fs::read(dst.as_std_path()).unwrap(), b"data_1LYZ\n");
    // idempotent overwrite
    Store::copy_file_atomic(&src, &dst).unwrap();
    assert_eq!(std::fs::read(dst.as_std_path()).unwrap(), b"data_1LYZ\n");
}

#[test]
fn locked_offline_cli_restores_only_matching_bytes() {
    use std::process::Command;

    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let cache = temp.path().join("cache");
    let source = cache.join("proteins/1LYZ/1LYZ.cif");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::create_dir_all(&project).unwrap();
    let command = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_kira-bm"))
            .current_dir(&project)
            .env("KIRA_BM_CACHE_DIR", &cache)
            .env("KIRA_BM_LINK_MODE", "copy")
            .arg("--non-interactive")
            .args(args)
            .output()
            .unwrap()
    };
    assert!(!command(&["verify"]).status.success());
    let lock_path = project.join("kira-bm.lock");
    std::fs::write(&source, b"data_original\n").unwrap();
    let mut lock = Lockfile::default();
    lock.upsert(LockEntry {
        dataset_type: "protein".into(),
        id: "1LYZ".into(),
        source: "rcsb".into(),
        format: Some("cif".into()),
        release: None,
        kind: LockKind::File,
        algorithm: "sha256".into(),
        digest: kira_biodata_manager::hashing::sha256_file(&source).unwrap(),
        resolved_path: ".kira-bm/proteins/1LYZ/1LYZ.cif".into(),
        size_bytes: None,
        recorded_at: String::new(),
        source_urls: vec![],
        options: None,
    });
    lock.save(&lock_path).unwrap();
    let expected_lock = std::fs::read(&lock_path).unwrap();
    let args = ["fetch", "--locked", "--offline"];
    assert!(command(&args).status.success());
    let restored = project.join(".kira-bm/proteins/1LYZ/1LYZ.cif");
    assert_eq!(std::fs::read(&restored).unwrap(), b"data_original\n");
    assert!(command(&["verify"]).status.success());

    std::fs::write(&source, b"data_wrong\n").unwrap();
    std::fs::write(&restored, b"data_previous\n").unwrap();
    assert!(!command(&args).status.success());
    assert_eq!(std::fs::read(&restored).unwrap(), b"data_previous\n");
    assert_eq!(std::fs::read(&lock_path).unwrap(), expected_lock);
}

#[test]
fn srr_variants_coexist_and_prune_removes_only_the_unrequested_format() {
    use std::process::Command;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let cache = root.join("cache");
    for (format, filename) in [("fastq", "reads.fastq.gz"), ("fasta", "reads.fasta.gz")] {
        let dir = cache.join(format!("srr/SRR123.{format}"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(filename), format).unwrap();
    }
    let command = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_kira-bm"))
            .current_dir(root)
            .env("KIRA_BM_CACHE_DIR", &cache)
            .arg("--non-interactive")
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    command(&["fetch", "srr:SRR123", "--offline", "--format", "fastq"]);
    command(&["fetch", "srr:SRR123", "--offline", "--format", "fasta"]);
    let lock_path = root.join("kira-bm.lock");
    assert_eq!(Lockfile::load(&lock_path).unwrap().entries.len(), 2);

    std::fs::write(
        root.join("kira-bm.json"),
        r#"{"srr":[{"id":"SRR123","format":"fastq"}]}"#,
    )
    .unwrap();
    command(&["prune"]);
    let lock = Lockfile::load(&lock_path).unwrap();
    assert!(lock.get("srr", "SRR123", Some("fastq")).is_some());
    assert!(lock.get("srr", "SRR123", Some("fasta")).is_none());
    assert!(
        root.join(".kira-bm/srr/SRR123.fastq/reads.fastq.gz")
            .is_file()
    );
    assert!(!root.join(".kira-bm/srr/SRR123.fasta").exists());
}

#[test]
fn fetch_recovers_project_metadata_and_lock_after_publication_was_interrupted() {
    let (_temp, store) = temp_store();
    let root = store.project_dir();
    let relative = "proteins/1LYZ/1LYZ.cif";
    let target = store.project_root().join(relative);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::write(&target, b"data_new\n").unwrap();
    let journal = store.project_root().join(".pending-publications");
    std::fs::create_dir_all(&journal).unwrap();
    let entry = LockEntry {
        dataset_type: "protein".into(),
        id: "1LYZ".into(),
        source: "rcsb".into(),
        format: Some("cif".into()),
        release: None,
        kind: LockKind::File,
        algorithm: "sha256".into(),
        digest: kira_biodata_manager::hashing::sha256_file(target.as_std_path()).unwrap(),
        resolved_path: format!(".kira-bm/{relative}"),
        size_bytes: None,
        recorded_at: String::new(),
        source_urls: vec![],
        options: None,
    };
    let record = serde_json::json!({
        "entry": entry,
        "metadata": {
            "dataset_type": "protein", "id": "1LYZ", "source": "rcsb", "format": "cif",
            "resolved_path": relative, "downloaded_at": "test", "tool": "test"
        }
    });
    let pending = journal.join("pending.json");
    std::fs::write(&pending, serde_json::to_vec(&record).unwrap()).unwrap();
    let result = std::process::Command::new(env!("CARGO_BIN_EXE_kira-bm"))
        .current_dir(root)
        .env("KIRA_BM_CACHE_DIR", store.cache_root())
        .args(["--non-interactive", "fetch", "protein:1LYZ", "--offline"])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(!pending.exists());
    assert!(Store::find_metadata(store.project_root(), "protein", "1LYZ", Some("cif")).is_some());
    assert_eq!(verify_project(&store).unwrap().verified, 1);
}

#[test]
fn default_cache_placement_isolates_in_place_writes() {
    let temp = tempfile::tempdir().unwrap();
    let cache = temp.path().join("cache");
    let source = cache.join("proteins/1LYZ/1LYZ.cif");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::write(&source, b"data_original\n").unwrap();
    let command = |project: &std::path::Path, args: &[&str]| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_kira-bm"))
            .current_dir(project)
            .env("KIRA_BM_CACHE_DIR", &cache)
            .env_remove("KIRA_BM_LINK_MODE")
            .arg("--non-interactive")
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    let a = temp.path().join("a");
    let b = temp.path().join("b");
    for project in [&a, &b] {
        std::fs::create_dir(project).unwrap();
        command(project, &["fetch", "protein:1LYZ", "--offline"]);
    }
    std::fs::write(
        a.join(".kira-bm/proteins/1LYZ/1LYZ.cif"),
        b"data_modified\n",
    )
    .unwrap();
    assert_eq!(std::fs::read(&source).unwrap(), b"data_original\n");
    command(&b, &["verify"]);
}
