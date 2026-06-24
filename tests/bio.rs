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
        b"data_test\nloop_\n_atom_site.group_PDB\n_atom_site.id\n_atom_site.label_atom_id\n_atom_site.label_comp_id\n_atom_site.label_asym_id\n_atom_site.label_seq_id\n_atom_site.Cartn_x\n_atom_site.Cartn_y\n_atom_site.Cartn_z\n_atom_site.occupancy\n_atom_site.B_iso_or_equiv\n_atom_site.type_symbol\nATOM 1 N MET A 1 11.000 12.000 13.000 1.00 20.00 N\nATOM 2 CA MET A 1 12.000 13.000 14.000 1.00 20.00 C\n",
    )
    .unwrap();
    let n = bio::cif_to_pdb(&cif, &pdb).unwrap();
    assert_eq!(n, 2);
    let n2 = bio::pdb_to_cif(&pdb, &cif2).unwrap();
    assert_eq!(n2, 2);
}
