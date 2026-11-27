use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

use kira_biodata_manager::utils::{DownloadOptions, download_file};

fn responses(replies: &'static [&'static str]) -> (String, std::thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        replies
            .iter()
            .map(|reply| {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(&stream);
                let mut request = String::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                    request.push_str(&line);
                }
                stream.write_all(reply.as_bytes()).unwrap();
                request.to_ascii_lowercase()
            })
            .collect()
    });
    (url, worker)
}

const PARTIAL: &str =
    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 6\r\nETag: \"v1\"\r\n\r\nabc";

#[test]
fn resumes_only_a_matching_range() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("result");
    let (url, server) = responses(&[
        PARTIAL,
        "HTTP/1.1 206 Partial Content\r\nConnection: close\r\nContent-Range: bytes 3-5/6\r\nContent-Length: 3\r\nETag: \"v1\"\r\n\r\ndef",
    ]);
    let result = download_file(
        &reqwest::blocking::Client::new(),
        &url,
        &file,
        &DownloadOptions::default(),
    )
    .unwrap();
    assert!(result.resumed);
    assert_eq!(std::fs::read(file).unwrap(), b"abcdef");
    let requests = server.join().unwrap();
    assert!(requests[1].contains("range: bytes=3-"));
    assert!(requests[1].contains("if-range: \"v1\""));
}

#[test]
fn wrong_range_does_not_replace_existing_file() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("result");
    std::fs::write(&file, b"previous").unwrap();
    let (url, server) = responses(&[
        PARTIAL,
        "HTTP/1.1 206 Partial Content\r\nConnection: close\r\nContent-Range: bytes 2-4/6\r\nContent-Length: 3\r\n\r\nxyz",
    ]);
    assert!(
        download_file(
            &reqwest::blocking::Client::new(),
            &url,
            &file,
            &DownloadOptions::default()
        )
        .is_err()
    );
    server.join().unwrap();
    assert_eq!(std::fs::read(&file).unwrap(), b"previous");
}

#[test]
fn provider_size_is_independent_of_http_size() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("result");
    let (url, server) =
        responses(&["HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 3\r\n\r\nabc"]);
    let options = DownloadOptions {
        expected_size: Some(6),
        ..DownloadOptions::default()
    };
    assert!(download_file(&reqwest::blocking::Client::new(), &url, &file, &options).is_err());
    server.join().unwrap();
    assert!(!file.exists());
}
