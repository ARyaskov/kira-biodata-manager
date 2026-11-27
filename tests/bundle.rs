use std::fs;
use std::path::Path;
use std::process::{Command, Output};

fn cli(project: &Path, cache: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_kira-bm"))
        .current_dir(project)
        .env("KIRA_BM_CACHE_DIR", cache)
        .arg("--non-interactive")
        .args(args)
        .output()
        .unwrap()
}

fn run(project: &Path, cache: &Path, args: &[&str]) {
    let result = cli(project, cache, args);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn bundle_transfers_a_locked_selection_into_an_empty_cache() {
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let restored = temp.path().join("restored");
    let cache = temp.path().join("cache");
    let fresh_cache = temp.path().join("fresh");
    fs::create_dir(&project).unwrap();
    fs::create_dir(&restored).unwrap();
    let protein = cache.join("proteins/1LYZ/1LYZ.cif");
    let sequence = cache.join("uniprot/P69905/P69905.fasta");
    for (file, contents) in [
        (&protein, b"data_fixture\n".as_slice()),
        (&sequence, b">synthetic\nACGT\n"),
    ] {
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, contents).unwrap();
    }
    run(&project, &cache, &["fetch", "protein:1LYZ", "--offline"]);
    run(&project, &cache, &["fetch", "uniprot:P69905", "--offline"]);
    run(
        &project,
        &cache,
        &["bundle", "export", "selected", "--key", "protein:1LYZ:cif"],
    );
    let selected = project.join("selected");
    assert!(!selected.join("artifacts/uniprot").exists());
    run(
        &restored,
        &fresh_cache,
        &["bundle", "import", selected.to_str().unwrap()],
    );
    fs::copy(selected.join("kira-bm.lock"), restored.join("kira-bm.lock")).unwrap();
    run(&restored, &fresh_cache, &["fetch", "--locked", "--offline"]);
    run(&restored, &fresh_cache, &["verify"]);
    assert_eq!(
        fs::read(restored.join(".kira-bm/proteins/1LYZ/1LYZ.cif")).unwrap(),
        b"data_fixture\n"
    );
    assert!(!restored.join(".kira-bm/uniprot").exists());

    let nested = cli(
        &project,
        &cache,
        &["bundle", "export", ".kira-bm/uniprot/P69905/nested/bundle"],
    );
    assert!(!nested.status.success());
    assert!(!project.join(".kira-bm/uniprot/P69905/nested").exists());

    run(&project, &cache, &["bundle", "export", "full"]);
    let full = project.join("full");
    let another_cache = temp.path().join("another");
    let bundled_fasta = full.join("artifacts/uniprot/P69905/P69905.fasta");
    fs::write(&bundled_fasta, b"damaged").unwrap();
    let invalid = cli(
        &restored,
        &another_cache,
        &["bundle", "import", full.to_str().unwrap()],
    );
    assert!(!invalid.status.success());
    assert!(!another_cache.join("proteins").exists());
    fs::copy(sequence, &bundled_fasta).unwrap();
    run(
        &restored,
        &another_cache,
        &["bundle", "import", full.to_str().unwrap()],
    );
    fs::copy(full.join("kira-bm.lock"), restored.join("kira-bm.lock")).unwrap();
    run(
        &restored,
        &another_cache,
        &["fetch", "--locked", "--offline"],
    );
    run(&restored, &another_cache, &["verify"]);
}
