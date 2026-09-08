use kira_biodata_manager::config::{
    Config, ConfigLoader, DoiEntry, GenomeEntry, ProteinEntry, SrrEntry, UniprotEntry,
    default_genome_include,
};
use kira_biodata_manager::domain::{Doi, ProteinFormat, SrrFormat, UniprotId};
use std::str::FromStr;

#[test]
fn parse_config_shorthand() {
    let config = Config {
        schema_version: None,
        proteins: vec![ProteinEntry::Shorthand("1LYZ".to_string())],
        genomes: vec![GenomeEntry::Shorthand("GCF_000005845.2".to_string())],
        srr: vec![SrrEntry::Shorthand("SRR014966".to_string())],
        uniprot: vec![UniprotEntry::Shorthand("P69905".to_string())],
        doi: vec![DoiEntry::Shorthand("10.1038/s41586-020-2649-2".to_string())],
        ..Config::default()
    };

    let resolved = ConfigLoader::resolve_config(config).unwrap();
    assert_eq!(resolved.schema_version, 1);
    assert_eq!(resolved.proteins.len(), 1);
    assert_eq!(resolved.genomes.len(), 1);
    assert_eq!(resolved.srr.len(), 1);
    assert_eq!(resolved.uniprot.len(), 1);
    assert_eq!(resolved.doi.len(), 1);
    assert_eq!(resolved.proteins[0].format, ProteinFormat::Cif);
    assert_eq!(resolved.genomes[0].include, default_genome_include());
    assert_eq!(resolved.srr[0].format, SrrFormat::Fastq);
    assert_eq!(
        resolved.uniprot[0].id,
        UniprotId::from_str("P69905").unwrap()
    );
    assert_eq!(
        resolved.doi[0].id,
        Doi::from_str("10.1038/s41586-020-2649-2").unwrap()
    );
}

#[test]
fn parse_config_json_with_all_dataset_types() {
    let json = r#"{
      "schema_version": 1,
      "proteins": ["1LYZ", {"id": "4V6X", "format": "cif"}],
      "genomes": [{"accession": "GCF_000005845.2", "include": ["gtf", "genome"]}],
      "srr": ["SRR014966", {"id": "DRR000001", "paired": true}],
      "uniprot": ["P69905", "P69905-2"],
      "doi": ["https://doi.org/10.1038/S41586-020-2649-2"],
      "expression": ["GSE102902"],
      "expression10x": [{"id": "GSE128033"}],
      "alphafold": ["P69905"],
      "ensembl": ["homo_sapiens@113"],
      "pfam": ["PF00001"],
      "knowledge": ["go", "go@2024-01-17", "kegg", "reactome"]
    }"#;
    let config: Config = serde_json::from_str(json).unwrap();
    let resolved = ConfigLoader::resolve_config(config).unwrap();
    assert_eq!(resolved.proteins.len(), 2);
    assert_eq!(resolved.genomes[0].include, vec!["genome", "gtf"]);
    assert!(resolved.srr[1].paired);
    assert_eq!(resolved.uniprot[1].id.as_str(), "P69905-2");
    assert_eq!(resolved.doi[0].id.as_str(), "10.1038/s41586-020-2649-2");
    assert_eq!(resolved.expression.len(), 1);
    assert_eq!(resolved.expression10x.len(), 1);
    assert_eq!(resolved.alphafold.len(), 1);
    assert_eq!(resolved.ensembl[0].as_canonical(), "homo_sapiens@113");
    assert_eq!(resolved.pfam.len(), 1);
    assert_eq!(resolved.knowledge.len(), 4);
    assert_eq!(resolved.specifiers().len(), 17);
}

#[test]
fn unknown_config_keys_are_rejected() {
    let json = r#"{ "proteins": ["1LYZ"], "expressions": ["GSE1"] }"#;
    let err = serde_json::from_str::<Config>(json).unwrap_err();
    assert!(err.to_string().contains("expressions"));
}
