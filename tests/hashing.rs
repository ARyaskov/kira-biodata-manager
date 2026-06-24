use kira_biodata_manager::hashing::{sha256_bytes, sha256_dir, sha256_file};

#[test]
fn sha256_bytes_known_vector() {
    assert_eq!(
        sha256_bytes(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn sha256_file_roundtrip() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("hello.txt");
    std::fs::write(&path, b"abc").unwrap();
    assert_eq!(
        sha256_file(&path).unwrap(),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn sha256_dir_is_order_stable_and_content_sensitive() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("d");
    std::fs::create_dir_all(root.join("a")).unwrap();
    std::fs::create_dir_all(root.join("b")).unwrap();
    std::fs::write(root.join("a/1.txt"), b"hello").unwrap();
    std::fs::write(root.join("b/2.txt"), b"world").unwrap();
    let digest1 = sha256_dir(&root).unwrap();
    let digest2 = sha256_dir(&root).unwrap();
    assert_eq!(digest1, digest2);

    std::fs::write(root.join("a/1.txt"), b"hello!").unwrap();
    let digest3 = sha256_dir(&root).unwrap();
    assert_ne!(digest1, digest3);
}
