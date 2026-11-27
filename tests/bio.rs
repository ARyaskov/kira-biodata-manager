use std::fs;

use kira_biodata_manager::bio;

#[test]
fn fasta_stats_basic() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("seq.fasta");
    fs::write(&path, b">a\nACGT\nACGT\n>b\nGCGC\n").unwrap();
    let stats = bio::stats(&path).unwrap();
    assert_eq!(stats.records, 2);
    assert_eq!(stats.total_bases, 12);
    assert_eq!(stats.min_length, 4);
    assert_eq!(stats.max_length, 8);
    assert!((stats.gc_percent - (8.0 / 12.0 * 100.0)).abs() < 0.001);
}

#[test]
fn fasta_region_extract() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("seq.fasta");
    fs::write(&path, b">chr1\nAAAACCCC\nGGGGTTTT\n").unwrap();
    let out = temp.path().join("region.fasta");
    let bytes = bio::extract_region(&path, "chr1:3-10", &out).unwrap();
    assert_eq!(bytes, 8);
    let content = fs::read_to_string(&out).unwrap();
    assert!(content.starts_with(">chr1:3-10"));
    assert!(content.contains("AACCCCGG"));
}

#[test]
fn cif_pdb_roundtrip_smoke() {
    let temp = tempfile::tempdir().unwrap();
    let cif = temp.path().join("tiny.cif");
    let pdb = temp.path().join("tiny.pdb");
    let cif2 = temp.path().join("tiny2.cif");
    fs::write(
        &cif,
        b"data_test\nloop_\n_atom_site.group_PDB\n_atom_site.id\n_atom_site.label_atom_id\n_atom_site.label_comp_id\n_atom_site.label_asym_id\n_atom_site.label_seq_id\n_atom_site.Cartn_x\n_atom_site.Cartn_y\n_atom_site.Cartn_z\n_atom_site.occupancy\n_atom_site.B_iso_or_equiv\n_atom_site.type_symbol\nATOM 1 N MET A 1 11.000 12.000 13.000 1.00 20.00 N ATOM 2 CA MET A 1\n12.000 13.000 14.000 1.00 20.00 C\n",
    )
    .unwrap();
    let n = bio::cif_to_pdb(&cif, &pdb).unwrap();
    assert_eq!(n, 2);
    let n2 = bio::pdb_to_cif(&pdb, &cif2).unwrap();
    assert_eq!(n2, 2);
}

#[test]
fn fastq_stats_streaming_with_crlf_and_quality() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("reads.fq");
    fs::write(&path, b"@r1\r\nACGT\r\n+\r\nIIII\r\n@r2\nGGCC\n+\n!!II\n").unwrap();
    let stats = bio::stats(&path).unwrap();
    assert_eq!(stats.records, 2);
    assert_eq!(stats.total_bases, 8);
    assert_eq!(stats.min_length, 4);
    assert!((stats.gc_percent - 75.0).abs() < 0.001);
    assert!((stats.q30_percent.unwrap() - 75.0).abs() < 0.001);
}

#[test]
fn detects_ncbi_fasta_extensions() {
    assert_eq!(
        bio::detect_format(std::path::Path::new("protein.faa")).unwrap(),
        "fasta"
    );
    assert_eq!(
        bio::detect_format(std::path::Path::new("cds.ffn.gz")).unwrap(),
        "fasta"
    );
    assert_eq!(
        bio::detect_format(std::path::Path::new("x.fq.gz")).unwrap(),
        "fastq"
    );
}

#[test]
fn region_uses_fai_index() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("g.fa");
    fs::write(&path, b">chr1 desc\nAAAACCCC\nGGGGTTTT\n>chr2\nTTTT\n").unwrap();
    // name, length, offset, line bases, line width
    fs::write(
        temp.path().join("g.fa.fai"),
        b"chr1\t16\t11\t8\t9\nchr2\t4\t35\t4\t5\n",
    )
    .unwrap();
    let out = temp.path().join("r.fa");
    let n = bio::extract_region(&path, "chr1:7-10", &out).unwrap();
    assert_eq!(n, 4);
    let content = fs::read_to_string(&out).unwrap();
    assert_eq!(content, ">chr1:7-10\nCCGG\n");
    let n = bio::extract_region(&path, "chr2:1-4", &out).unwrap();
    assert_eq!(n, 4);
    assert!(fs::read_to_string(&out).unwrap().contains("TTTT"));
}

#[test]
fn cif_to_pdb_models_altloc_and_pdb_short_lines() {
    let temp = tempfile::tempdir().unwrap();
    let cif = temp.path().join("m.cif");
    let mut text = String::from("data_m\nloop_\n");
    for col in [
        "group_PDB",
        "id",
        "type_symbol",
        "label_atom_id",
        "label_alt_id",
        "label_comp_id",
        "label_asym_id",
        "label_seq_id",
        "pdbx_PDB_ins_code",
        "Cartn_x",
        "Cartn_y",
        "Cartn_z",
        "occupancy",
        "B_iso_or_equiv",
        "pdbx_PDB_model_num",
    ] {
        text.push_str(&format!("_atom_site.{col}\n"));
    }
    text.push_str("ATOM 1 C CA A MET A 1 ? 1.0 2.0 3.0 0.50 20.0 1\n");
    text.push_str("ATOM 2 C CA B MET A 1 ? 1.1 2.1 3.1 0.50 20.0 1\n");
    text.push_str("HETATM 3 CA CA . CA A 2 A 5.0 6.0 7.0 1.00 30.0 1\n");
    text.push_str("ATOM 4 C \"C1'\" . MET A 1 ? 1.0 2.0 3.0 1.00 20.0 2\n#\n");
    fs::write(&cif, text).unwrap();
    let pdb = temp.path().join("m.pdb");
    let n = bio::cif_to_pdb(&cif, &pdb).unwrap();
    assert_eq!(n, 4);
    let text = fs::read_to_string(&pdb).unwrap();
    assert!(text.contains("MODEL        1"));
    assert!(text.contains("ENDMDL"));
    assert!(text.contains("MODEL        2"));
    let lines: Vec<&str> = text.lines().collect();
    let atom1 = lines.iter().find(|l| l.starts_with("ATOM      1")).unwrap();
    assert_eq!(&atom1[12..17], " CA A"); // alpha carbon, altloc A
    let hetatm = lines.iter().find(|l| l.starts_with("HETATM")).unwrap();
    assert_eq!(&hetatm[12..16], "CA  "); // calcium: 2-letter element starts in column 13
    assert_eq!(&hetatm[26..27], "A"); // insertion code
    assert_eq!(&hetatm[76..78], "CA");

    // round trip, plus an old-style short ATOM record without element column
    let mut short = text.clone();
    short.push_str("ATOM      9  N   ALA A   3      10.000  11.000  12.000\n");
    let pdb2 = temp.path().join("short.pdb");
    fs::write(&pdb2, short).unwrap();
    let cif2 = temp.path().join("back.cif");
    let n2 = bio::pdb_to_cif(&pdb2, &cif2).unwrap();
    assert_eq!(n2, 5);
    let back = fs::read_to_string(&cif2).unwrap();
    assert!(back.contains("_atom_site.pdbx_PDB_model_num"));
    assert!(back.contains("\"C1'\""));
    assert!(back.lines().any(|l| l.starts_with("ATOM 9 N N . ALA A")));
}

#[test]
fn cif_to_pdb_rejects_unrepresentable_chain() {
    let temp = tempfile::tempdir().unwrap();
    let cif = temp.path().join("big.cif");
    fs::write(&cif, b"loop_\n_atom_site.group_PDB\n_atom_site.id\n_atom_site.label_atom_id\n_atom_site.label_comp_id\n_atom_site.label_asym_id\n_atom_site.label_seq_id\n_atom_site.Cartn_x\n_atom_site.Cartn_y\n_atom_site.Cartn_z\n_atom_site.occupancy\n_atom_site.B_iso_or_equiv\n_atom_site.type_symbol\nATOM 1 N MET AB 1 1 2 3 1.0 2.0 N\n").unwrap();
    let err = bio::cif_to_pdb(&cif, &temp.path().join("x.pdb")).unwrap_err();
    assert!(matches!(
        err,
        kira_biodata_manager::error::KiraError::Conversion(_)
    ));
}

#[test]
fn fastq_stats_rejects_malformed_records() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("reads.fq");
    for record in ["@r\nAC\n-\nII\n", "@r\nAC\n+\nI\n"] {
        fs::write(&path, record).unwrap();
        assert!(bio::stats(&path).is_err());
    }
}
