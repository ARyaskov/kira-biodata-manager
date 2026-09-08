use std::path::PathBuf;

use kira_biodata_manager::app::detect_10x_bundles;
use kira_biodata_manager::geo::parse_soft;
use kira_biodata_manager::providers::alphafold::parse_prediction_response;
use kira_biodata_manager::providers::ena::parse_filereport;
use kira_biodata_manager::providers::ensembl::{FastaVariant, fasta_url, gtf_url};
use kira_biodata_manager::srr::classify_fastq;

#[test]
fn split3_orphan_file_is_not_mistaken_for_mate_one() {
    // fasterq-dump --split-3 output: sorted lexicographically the orphan
    // SRR014966.fastq comes *before* SRR014966_1.fastq
    let files = vec![
        PathBuf::from("/tmp/SRR014966.fastq"),
        PathBuf::from("/tmp/SRR014966_1.fastq"),
        PathBuf::from("/tmp/SRR014966_2.fastq"),
    ];
    let layout = classify_fastq(&files);
    assert!(layout.is_paired());
    assert_eq!(
        layout.read1.unwrap(),
        PathBuf::from("/tmp/SRR014966_1.fastq")
    );
    assert_eq!(
        layout.read2.unwrap(),
        PathBuf::from("/tmp/SRR014966_2.fastq")
    );
    assert_eq!(
        layout.unpaired.unwrap(),
        PathBuf::from("/tmp/SRR014966.fastq")
    );
    assert!(layout.single.is_none());
}

#[test]
fn single_end_and_ena_gz_layouts() {
    let single = classify_fastq(&[PathBuf::from("ERR123.fastq.gz")]);
    assert!(!single.is_paired());
    assert_eq!(single.single.unwrap(), PathBuf::from("ERR123.fastq.gz"));

    let ena = classify_fastq(&[
        PathBuf::from("ERR123_2.fastq.gz"),
        PathBuf::from("ERR123_1.fastq.gz"),
    ]);
    assert!(ena.is_paired());
    assert!(ena.unpaired.is_none());
}

#[test]
fn geo_10x_bundles_with_sample_prefixes() {
    let urls = vec![
        "ftp://ftp.ncbi.nlm.nih.gov/geo/samples/GSM3660nnn/GSM3660641/suppl/GSM3660641_SC14NOR_barcodes.tsv.gz".to_string(),
        "ftp://ftp.ncbi.nlm.nih.gov/geo/samples/GSM3660nnn/GSM3660641/suppl/GSM3660641_SC14NOR_genes.tsv.gz".to_string(),
        "ftp://ftp.ncbi.nlm.nih.gov/geo/samples/GSM3660nnn/GSM3660641/suppl/GSM3660641_SC14NOR_matrix.mtx.gz".to_string(),
        "ftp://ftp.ncbi.nlm.nih.gov/geo/samples/GSM3660nnn/GSM3660642/suppl/GSM3660642_SC31NOR_barcodes.tsv.gz".to_string(),
        "ftp://ftp.ncbi.nlm.nih.gov/geo/samples/GSM3660nnn/GSM3660642/suppl/GSM3660642_SC31NOR_matrix.mtx.gz".to_string(),
        "ftp://ftp.ncbi.nlm.nih.gov/geo/series/GSE128nnn/GSE128033/suppl/GSE128033_RAW.tar".to_string(),
    ];
    let bundles = detect_10x_bundles(&urls);
    assert_eq!(bundles.len(), 1, "only the complete triplet is a bundle");
    assert_eq!(bundles[0].urls.len(), 3);
    assert!(bundles[0].urls.iter().all(|u| u.contains("GSM3660641")));
}

#[test]
fn soft_parser_tracks_sample_files_and_organism() {
    let soft = "^SERIES = GSE1\n!Series_title = x\n!Series_supplementary_file = ftp://x/suppl/GSE1_RAW.tar\n!Series_supplementary_file = NONE\n^SAMPLE = GSM1\n!Sample_organism_ch1 = Homo sapiens\n!Sample_supplementary_file_1 = ftp://x/suppl/GSM1_a.txt.gz\n^SAMPLE = GSM2\n!Sample_supplementary_file_1 = ftp://x/suppl/GSM2_a.txt.gz\n";
    let summary = parse_soft(soft.as_bytes()).unwrap();
    assert_eq!(summary.organism.as_deref(), Some("Homo sapiens"));
    assert_eq!(summary.series_files, vec!["ftp://x/suppl/GSE1_RAW.tar"]);
    assert_eq!(summary.sample_files.len(), 2);
    assert_eq!(summary.sample_files[1].0, "GSM2");
    assert_eq!(summary.all_urls().len(), 3);
}

#[test]
fn ensembl_urls_use_coordinate_system_not_patch_name() {
    assert_eq!(
        fasta_url("homo_sapiens", "GRCh38", 113, FastaVariant::PrimaryAssembly),
        "https://ftp.ensembl.org/pub/release-113/fasta/homo_sapiens/dna/Homo_sapiens.GRCh38.dna.primary_assembly.fa.gz"
    );
    assert_eq!(
        gtf_url("mus_musculus", "GRCm39", 113),
        "https://ftp.ensembl.org/pub/release-113/gtf/mus_musculus/Mus_musculus.GRCm39.113.gtf.gz"
    );
}

#[test]
fn alphafold_prediction_response_is_parsed() {
    let payload = serde_json::json!([{
        "modelEntityId": "AF-P69905-F1",
        "latestVersion": 6,
        "sequenceStart": 1,
        "sequenceEnd": 142,
        "globalMetricValue": 98.06,
        "cifUrl": "https://alphafold.ebi.ac.uk/files/AF-P69905-F1-model_v6.cif",
        "pdbUrl": "https://alphafold.ebi.ac.uk/files/AF-P69905-F1-model_v6.pdb",
        "paeDocUrl": "https://alphafold.ebi.ac.uk/files/AF-P69905-F1-predicted_aligned_error_v6.json"
    }]);
    let models = parse_prediction_response(&payload);
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].version, 6);
    assert!(models[0].cif_url.as_deref().unwrap().ends_with("_v6.cif"));
    assert!(models[0].pae_url.is_some());
}

#[test]
fn ena_filereport_is_parsed() {
    let id = "SRR014966".parse().unwrap();
    let tsv = "run_accession\tfastq_ftp\tfastq_md5\tfastq_bytes\nSRR014966\tftp.sra.ebi.ac.uk/vol1/fastq/SRR014/SRR014966/SRR014966_1.fastq.gz;ftp.sra.ebi.ac.uk/vol1/fastq/SRR014/SRR014966/SRR014966_2.fastq.gz\taaa;bbb\t10;20\n";
    let report = parse_filereport(tsv, &id).unwrap();
    assert_eq!(report.files.len(), 2);
    assert_eq!(
        report.files[0].url,
        "https://ftp.sra.ebi.ac.uk/vol1/fastq/SRR014/SRR014966/SRR014966_1.fastq.gz"
    );
    assert_eq!(report.files[1].md5.as_deref(), Some("bbb"));
    assert_eq!(report.files[1].bytes, Some(20));

    let empty = parse_filereport(
        "run_accession\tfastq_ftp\tfastq_md5\tfastq_bytes\nSRR1\t\t\t\n",
        &id,
    )
    .unwrap();
    assert!(empty.files.is_empty());
}
