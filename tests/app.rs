use std::path::Path;
use std::sync::Mutex;

use camino::Utf8PathBuf;

use kira_biodata_manager::app::{App, FetchOptions, FetchOverrides};
use kira_biodata_manager::domain::{
    DatasetSpecifier, GenomeAccession, GeoSeriesAccession, ProteinFormat, ProteinId, SrrId,
    UniprotId,
};
use kira_biodata_manager::error::KiraError;
use kira_biodata_manager::geo::GeoClient;
use kira_biodata_manager::knowledge::KnowledgeClient;
use kira_biodata_manager::ncbi::{DownloadInfo, NcbiClient};
use kira_biodata_manager::output::JsonOutput;
use kira_biodata_manager::rcsb::{RcsbClient, RcsbMetadata};
use kira_biodata_manager::srr::{SrrClient, ToolInfo};
use kira_biodata_manager::store::Store;
use kira_biodata_manager::uniprot::{UniprotClient, UniprotRecord};

#[derive(Default)]
struct MockNcbi;

impl NcbiClient for MockNcbi {
    fn download_protein(
        &self,
        _id: &ProteinId,
        _format: ProteinFormat,
        _destination: &Path,
    ) -> Result<DownloadInfo, KiraError> {
        Err(KiraError::NcbiHttp("not implemented".to_string()))
    }

    fn download_genome(
        &self,
        _accession: &GenomeAccession,
        include: &[String],
        destination: &Path,
    ) -> Result<DownloadInfo, KiraError> {
        use std::io::Write;
        let mut zip = zip::ZipWriter::new(std::fs::File::create(destination).unwrap());
        for item in include {
            zip.start_file(item, zip::write::SimpleFileOptions::default())
                .unwrap();
            zip.write_all(item.as_bytes()).unwrap();
        }
        zip.finish().unwrap();
        Ok(DownloadInfo { is_zip: true })
    }
}

#[derive(Default)]
struct MockRcsb {
    calls: Mutex<usize>,
}

impl RcsbClient for MockRcsb {
    fn download_structure(
        &self,
        _id: &ProteinId,
        _format: ProteinFormat,
        _destination: &Path,
    ) -> Result<(), KiraError> {
        let mut guard = self.calls.lock().unwrap();
        *guard += 1;
        Ok(())
    }

    fn fetch_metadata(&self, _id: &ProteinId) -> Result<RcsbMetadata, KiraError> {
        Err(KiraError::RcsbHttp("not implemented".to_string()))
    }
}

#[derive(Default)]
struct MockSrr;

impl SrrClient for MockSrr {
    fn download_fastq(
        &self,
        _id: &SrrId,
        _paired: bool,
        _destination_dir: &Path,
    ) -> Result<Vec<std::path::PathBuf>, KiraError> {
        Err(KiraError::MissingTool("mock".to_string()))
    }

    fn tool_info(&self) -> ToolInfo {
        ToolInfo {
            datasets: None,
            sra_toolkit: None,
        }
    }
}

#[derive(Default)]
struct MockUniprot;

impl UniprotClient for MockUniprot {
    fn fetch(&self, _id: &UniprotId) -> Result<UniprotRecord, KiraError> {
        Err(KiraError::UniprotHttp("not implemented".to_string()))
    }
}

#[derive(Default)]
struct MockGeo;

impl GeoClient for MockGeo {
    fn fetch_soft(
        &self,
        _accession: &GeoSeriesAccession,
        _destination: &Path,
    ) -> Result<(), KiraError> {
        Err(KiraError::GeoHttp("not implemented".to_string()))
    }

    fn download_url(&self, _url: &str, _destination: &Path) -> Result<(), KiraError> {
        Err(KiraError::GeoHttp("not implemented".to_string()))
    }
}

#[derive(Default)]
struct MockKnowledge;

impl KnowledgeClient for MockKnowledge {
    fn download_go(
        &self,
        _release: Option<&str>,
        _destination: &Path,
    ) -> Result<Vec<u8>, KiraError> {
        Err(KiraError::KnowledgeHttp("not implemented".to_string()))
    }

    fn download_kegg_pathways(&self, _destination: &Path) -> Result<(), KiraError> {
        Err(KiraError::KnowledgeHttp("not implemented".to_string()))
    }

    fn download_kegg_pathway_links(&self, _destination: &Path) -> Result<(), KiraError> {
        Err(KiraError::KnowledgeHttp("not implemented".to_string()))
    }

    fn download_reactome_pathways(&self, _destination: &Path) -> Result<(), KiraError> {
        Err(KiraError::KnowledgeHttp("not implemented".to_string()))
    }

    fn download_reactome_mappings(&self, _destination: &Path) -> Result<(), KiraError> {
        Err(KiraError::KnowledgeHttp("not implemented".to_string()))
    }
}

fn make_app(store: Store) -> App<MockNcbi, MockRcsb, MockSrr, MockUniprot, MockGeo, MockKnowledge> {
    App::<MockNcbi, MockRcsb, MockSrr, MockUniprot, MockGeo, MockKnowledge>::new(
        store,
        MockNcbi,
        MockRcsb::default(),
        MockSrr,
        MockUniprot,
        MockGeo,
        MockKnowledge,
    )
}

fn temp_store() -> (tempfile::TempDir, Store) {
    let temp = tempfile::tempdir().unwrap();
    let project_root = Utf8PathBuf::from_path_buf(temp.path().join("project")).unwrap();
    let cache_root = Utf8PathBuf::from_path_buf(temp.path().join("cache")).unwrap();
    let store = Store::new_with_paths(project_root, cache_root);
    store.ensure_project_root().unwrap();
    store.ensure_cache_root().unwrap();
    (temp, store)
}

#[test]
fn fetch_prefers_cache_over_download() {
    let (_temp, store) = temp_store();

    let id: ProteinId = "1LYZ".parse().unwrap();
    let cache_path = store.cache_protein_path(&id, ProteinFormat::Cif);
    if let Some(parent) = cache_path.parent() {
        std::fs::create_dir_all(parent.as_std_path()).unwrap();
    }
    std::fs::write(cache_path.as_std_path(), b"data").unwrap();

    let app = make_app(store);
    let options = FetchOptions::default();

    let result = app
        .fetch(
            Some(DatasetSpecifier::Protein(id)),
            None,
            FetchOverrides::default(),
            options,
            &JsonOutput,
        )
        .unwrap();

    assert_eq!(result.items[0].action, "cache");
}

#[test]
fn list_is_empty_for_fresh_store() {
    let (_temp, store) = temp_store();
    let app = make_app(store);
    let result = app.list(&JsonOutput).unwrap();
    assert!(result.datasets.is_empty());
}

#[test]
fn clear_removes_project_store() {
    let (_temp, store) = temp_store();
    let id: ProteinId = "1LYZ".parse().unwrap();
    let p = store.project_protein_path(&id, ProteinFormat::Cif);
    std::fs::create_dir_all(p.parent().unwrap().as_std_path()).unwrap();
    std::fs::write(p.as_std_path(), b"data").unwrap();

    let app = make_app(store);
    let result = app.clear(&JsonOutput).unwrap();
    assert!(result.cleared);
}

#[test]
fn info_returns_not_found_for_missing() {
    let (_temp, store) = temp_store();
    let app = make_app(store);
    let id: ProteinId = "9XYZ".parse().unwrap();
    let result = app.info(DatasetSpecifier::Protein(id), &JsonOutput);
    assert!(matches!(result, Err(KiraError::DatasetNotFound(_))));
}

#[test]
fn genome_include_variants_coexist_and_prune_independently() {
    use kira_biodata_manager::config::{Config, ConfigLoader};
    use kira_biodata_manager::lock::Lockfile;

    let (_temp, store) = temp_store();
    let app = make_app(store.clone());
    let config = |items: &str| {
        ConfigLoader::resolve_config(serde_json::from_str::<Config>(items).unwrap()).unwrap()
    };
    let both = config(
        r#"{"genomes":[
        {"accession":"GCF_000005845.2","include":["genome"]},
        {"accession":"GCF_000005845.2","include":["gff3","genome"]},
        {"accession":"GCF_000005845.2","include":["genome","GFF3"]}
    ]}"#,
    );
    let result = app
        .fetch(
            None,
            Some(&both),
            FetchOverrides::default(),
            FetchOptions::default(),
            &JsonOutput,
        )
        .unwrap();
    assert_eq!(result.failed, 0);
    let paths: Vec<_> = result
        .items
        .iter()
        .map(|item| Path::new(item.project_path.as_deref().unwrap()))
        .collect();
    assert_ne!(paths[0], paths[1]);
    assert_eq!(paths[1], paths[2]);
    assert_eq!(result.items[2].action, "project");
    assert!(paths[1].join("gff3").is_file());
    let single = config(r#"{"genomes":[{"accession":"GCF_000005845.2","include":["genome"]}]}"#);
    kira_biodata_manager::ops::prune_project(&store, &single).unwrap();
    assert!(paths[0].join("genome").is_file());
    assert!(!paths[1].exists());
    assert_eq!(
        Lockfile::load(&Lockfile::project_path(store.project_root()))
            .unwrap()
            .entries
            .len(),
        1
    );
}
