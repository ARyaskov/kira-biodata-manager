use camino::Utf8PathBuf;

use kira_biodata_manager::index::Index;
use kira_biodata_manager::store::{Metadata, Store};

fn build_store_with_metadata() -> (tempfile::TempDir, Store) {
    let temp = tempfile::tempdir().unwrap();
    let project_root = Utf8PathBuf::from_path_buf(temp.path().join("project")).unwrap();
    let cache_root = Utf8PathBuf::from_path_buf(temp.path().join("cache")).unwrap();
    let store = Store::new_with_paths(project_root, cache_root);
    store.ensure_project_root().unwrap();

    let meta = Metadata {
        source: "uniprot".to_string(),
        dataset_type: "uniprot".to_string(),
        id: "P69905".to_string(),
        format: None,
        downloaded_at: "2024-01-01T00:00:00Z".to_string(),
        tool: "kira-bm/test".to_string(),
        resolved_path: store
            .project_uniprot_dir(&"P69905".parse().unwrap())
            .to_string(),
        options: None,
    };
    Store::write_metadata(&store.project_metadata_path("uniprot", "P69905"), &meta).unwrap();
    let uniprot_dir = store.project_uniprot_dir(&"P69905".parse().unwrap());
    std::fs::create_dir_all(uniprot_dir.as_std_path()).unwrap();
    std::fs::write(
        uniprot_dir.join("metadata.json").as_std_path(),
        r#"{"protein_name":"Hemoglobin subunit alpha","organism":"Homo sapiens","cross_references":{"pdb":["1A3N","1A0I"]}}"#,
    )
    .unwrap();
    (temp, store)
}

#[test]
fn rebuild_and_search() {
    let (_temp, store) = build_store_with_metadata();
    let mut index = Index::open(&store).unwrap();
    let report = index.rebuild(&store).unwrap();
    assert_eq!(report.indexed, 1);

    let hits = index.search("hemoglobin", 10).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "P69905");

    let by_org = index.search("Homo sapiens", 10).unwrap();
    assert_eq!(by_org.len(), 1);
}

#[test]
fn xrefs_for_uniprot() {
    let (_temp, store) = build_store_with_metadata();
    let mut index = Index::open(&store).unwrap();
    index.rebuild(&store).unwrap();
    let refs = index.xrefs("uniprot", "P69905").unwrap();
    let targets: Vec<&str> = refs.iter().map(|r| r.target.as_str()).collect();
    assert!(targets.contains(&"1A3N"));
}

#[test]
fn search_keeps_both_formats_of_one_structure() {
    let (_temp, store) = build_store_with_metadata();
    for format in ["cif", "pdb"] {
        let metadata = Metadata {
            dataset_type: "protein".into(),
            id: "1LYZ".into(),
            source: "rcsb".into(),
            format: Some(format.into()),
            resolved_path: format!("proteins/1LYZ/1LYZ.{format}"),
            downloaded_at: String::new(),
            tool: String::new(),
            options: None,
        };
        Store::write_metadata(
            &store.project_metadata_path_fmt("protein", "1LYZ", Some(format)),
            &metadata,
        )
        .unwrap();
    }
    let mut index = Index::open(&store).unwrap();
    index.rebuild(&store).unwrap();
    let hits = index.search("1LYZ", 10).unwrap();
    let formats: Vec<_> = hits.iter().map(|hit| hit.format.as_deref()).collect();
    assert_eq!(formats, [Some("cif"), Some("pdb")]);
}
