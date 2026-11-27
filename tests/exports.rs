use std::fs;
use std::process::Command;

use camino::Utf8Path;
use kira_biodata_manager::store::{Metadata, Store};

#[test]
fn cli_exports_workflow_inputs_and_explicit_sample_mapping() {
    let temp = tempfile::tempdir().unwrap();
    let root = Utf8Path::from_path(temp.path()).unwrap();
    let store = Store::new_with_paths(root.join(".kira-bm"), root.join("cache"));
    for (id, files) in [
        ("SRR123", vec!["reads_1.fastq.gz", "reads_2.fastq.gz"]),
        ("SRR124", vec!["reads_1.fastq.gz", "reads_2.fastq.gz"]),
        ("SRR125", vec!["reads.fastq.gz"]),
    ] {
        let path = format!("srr/{id}");
        let run = store.project_root().join(&path);
        fs::create_dir_all(&run).unwrap();
        for file in files {
            fs::write(run.join(file), "").unwrap();
        }
        let metadata = Metadata {
            dataset_type: "srr".into(),
            id: id.into(),
            source: "sra".into(),
            format: Some("fastq".into()),
            resolved_path: path,
            downloaded_at: String::new(),
            tool: String::new(),
            options: None,
        };
        Store::write_metadata(
            &store.project_metadata_path_fmt("srr", id, Some("fastq")),
            &metadata,
        )
        .unwrap();
    }
    fs::write(
        root.join("samples.json"),
        r#"{"SRR123":{"sample":"sample_a","strandedness":"auto"},"SRR124":{"sample":"sample_a","strandedness":"auto"},"SRR125":{"sample":"sample_b","strandedness":"reverse"}}"#,
    )
    .unwrap();
    let export = |options: &[&str]| {
        let result = Command::new(env!("CARGO_BIN_EXE_kira-bm"))
            .current_dir(root)
            .env("KIRA_BM_CACHE_DIR", store.cache_root())
            .args(["--non-interactive", "export"])
            .args(options)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    };
    export(&["--target", "manifest", "--output", "manifest.json"]);
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["schema_version"], 1);
    assert_eq!(manifest["datasets"][0]["files"][1]["role"], "read2");
    export(&["--target", "snakemake", "--output", "Snakefile"]);
    let snakefile = fs::read_to_string(root.join("Snakefile")).unwrap();
    assert!(snakefile.contains("reads_1.fastq.gz"));
    assert!(!snakefile.contains("directory("));
    export(&[
        "--target",
        "nf-core-rnaseq",
        "--samples",
        "samples.json",
        "--output",
        "samplesheet.csv",
    ]);
    let sheet = fs::read_to_string(root.join("samplesheet.csv")).unwrap();
    let lines: Vec<_> = sheet.lines().collect();
    assert_eq!(lines[0], "sample,fastq_1,fastq_2,strandedness");
    assert!(lines[1].starts_with("sample_a,") && lines[1].contains("reads_2.fastq.gz,auto"));
    assert!(lines[2].starts_with("sample_a,") && lines[2].contains("SRR124"));
    assert!(lines[3].starts_with("sample_b,") && lines[3].ends_with("reads.fastq.gz,,reverse"));
}
