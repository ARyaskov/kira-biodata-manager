use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};

use crate::error::KiraError;
use crate::utils::{DownloadOptions, download_file, send_with_retries};

pub const GO_CURRENT_URL: &str = "https://purl.obolibrary.org/obo/go/go-basic.obo";
pub const KEGG_PATHWAY_LIST_URL: &str = "https://rest.kegg.jp/list/pathway";
pub const KEGG_PATHWAY_KO_URL: &str = "https://rest.kegg.jp/link/pathway/ko";
pub const KEGG_INFO_URL: &str = "https://rest.kegg.jp/info/kegg";
pub const REACTOME_PATHWAYS_URL: &str =
    "https://reactome.org/download/current/ReactomePathways.txt";
pub const REACTOME_UNIPROT_URL: &str = "https://reactome.org/download/current/UniProt2Reactome.txt";
pub const REACTOME_VERSION_URL: &str = "https://reactome.org/ContentService/data/database/version";

/// KEGG's REST API is free for academic use only; commercial users need a
/// licence from Pathway Solutions. Recorded in the dataset metadata.
pub const KEGG_LICENSE_NOTE: &str =
    "KEGG REST API data is provided for academic use only (https://www.kegg.jp/kegg/legal.html)";

pub fn go_release_url(release: &str) -> String {
    format!("https://release.geneontology.org/{release}/ontology/go-basic.obo")
}

pub trait KnowledgeClient: Send + Sync {
    /// Downloads `go-basic.obo` (current release, or the dated release when
    /// `release` is given) and returns the first few KB for header parsing.
    fn download_go(&self, release: Option<&str>, destination: &Path) -> Result<Vec<u8>, KiraError>;
    fn download_kegg_pathways(&self, destination: &Path) -> Result<(), KiraError>;
    fn download_kegg_pathway_links(&self, destination: &Path) -> Result<(), KiraError>;
    fn download_reactome_pathways(&self, destination: &Path) -> Result<(), KiraError>;
    fn download_reactome_mappings(&self, destination: &Path) -> Result<(), KiraError>;
    /// KEGG release string from `/info/kegg`, when reachable.
    fn kegg_release(&self) -> Result<Option<String>, KiraError> {
        Ok(None)
    }
    /// Reactome database version, when reachable.
    fn reactome_version(&self) -> Result<Option<String>, KiraError> {
        Ok(None)
    }
}

#[derive(Clone)]
pub struct KnowledgeHttpClient {
    client: Client,
}

impl KnowledgeHttpClient {
    pub fn new() -> Result<Self, KiraError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            USER_AGENT,
            HeaderValue::from_str(&format!("kira-bm/{}", env!("CARGO_PKG_VERSION")))
                .map_err(|err| KiraError::Filesystem(err.to_string()))?,
        );
        let client = Client::builder()
            .default_headers(headers)
            .connect_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|err| KiraError::KnowledgeHttp(err.to_string()))?;
        Ok(Self { client })
    }

    fn stream_to_file(&self, url: &str, destination: &Path) -> Result<(), KiraError> {
        download_file(&self.client, url, destination, &DownloadOptions::default())
            .map(|_| ())
            .map_err(|err| match err {
                KiraError::Download(msg) => KiraError::KnowledgeHttp(msg),
                other => other,
            })
    }

    fn fetch_text(&self, url: &str) -> Result<Option<String>, KiraError> {
        let response = send_with_retries(|| self.client.get(url), KiraError::KnowledgeHttp)?;
        if !response.status().is_success() {
            return Ok(None);
        }
        response
            .text()
            .map(Some)
            .map_err(|err| KiraError::KnowledgeHttp(err.to_string()))
    }
}

impl KnowledgeClient for KnowledgeHttpClient {
    fn download_go(&self, release: Option<&str>, destination: &Path) -> Result<Vec<u8>, KiraError> {
        const HEADER_SAMPLE_BYTES: usize = 8 * 1024;
        let url = match release {
            Some(r) => go_release_url(r),
            None => GO_CURRENT_URL.to_string(),
        };
        self.stream_to_file(&url, destination)?;
        let mut file =
            File::open(destination).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut buf = vec![0u8; HEADER_SAMPLE_BYTES];
        let n = file
            .read(&mut buf)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        buf.truncate(n);
        Ok(buf)
    }

    fn download_kegg_pathways(&self, destination: &Path) -> Result<(), KiraError> {
        self.stream_to_file(KEGG_PATHWAY_LIST_URL, destination)
    }

    fn download_kegg_pathway_links(&self, destination: &Path) -> Result<(), KiraError> {
        self.stream_to_file(KEGG_PATHWAY_KO_URL, destination)
    }

    fn download_reactome_pathways(&self, destination: &Path) -> Result<(), KiraError> {
        self.stream_to_file(REACTOME_PATHWAYS_URL, destination)
    }

    fn download_reactome_mappings(&self, destination: &Path) -> Result<(), KiraError> {
        self.stream_to_file(REACTOME_UNIPROT_URL, destination)
    }

    fn kegg_release(&self) -> Result<Option<String>, KiraError> {
        Ok(self
            .fetch_text(KEGG_INFO_URL)?
            .and_then(|text| parse_kegg_release(&text)))
    }

    fn reactome_version(&self) -> Result<Option<String>, KiraError> {
        Ok(self
            .fetch_text(REACTOME_VERSION_URL)?
            .map(|t| t.trim().trim_matches('"').to_string())
            .filter(|t| !t.is_empty()))
    }
}

/// Extracts `data-version` (release) and `date` from an OBO header.
/// `releases/2024-01-17` is normalised to `2024-01-17`.
pub fn parse_go_header(content: &[u8]) -> (Option<String>, Option<String>) {
    let mut version = None;
    let mut date = None;
    let text = String::from_utf8_lossy(content);
    for line in text.lines().take(50) {
        if let Some(value) = line.strip_prefix("data-version:") {
            let value = value.trim();
            let value = value.strip_prefix("releases/").unwrap_or(value);
            version = Some(value.to_string());
        }
        if let Some(value) = line.strip_prefix("date:") {
            date = Some(value.trim().to_string());
        }
    }
    (version, date)
}

/// `kegg  Release 111.0+/09-08, Sep 26` -> `111.0+/09-08`
pub fn parse_kegg_release(info: &str) -> Option<String> {
    for line in info.lines() {
        if let Some(idx) = line.find("Release ") {
            let rest = &line[idx + "Release ".len()..];
            let release = rest.split([',', ' ']).next().unwrap_or("").trim();
            if !release.is_empty() {
                return Some(release.to_string());
            }
        }
    }
    None
}
