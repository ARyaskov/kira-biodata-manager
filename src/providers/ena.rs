use std::fs::File;
use std::io::BufWriter;
use std::path::{Path, PathBuf};
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};

use crate::domain::SrrId;
use crate::error::KiraError;
use crate::utils::{build_query_url, send_with_retries};

const ENA_FILEREPORT: &str = "https://www.ebi.ac.uk/ena/portal/api/filereport";

pub trait EnaClient: Send + Sync {
    fn list_fastq_urls(&self, id: &SrrId) -> Result<EnaRunReport, KiraError>;
    fn download_fastq(&self, id: &SrrId, destination_dir: &Path)
    -> Result<Vec<PathBuf>, KiraError>;
}

#[derive(Debug, Clone)]
pub struct EnaRunReport {
    pub run_accession: String,
    pub fastq_urls: Vec<String>,
    pub md5: Vec<String>,
    pub bytes: Vec<u64>,
}

#[derive(Clone)]
pub struct EnaHttpClient {
    client: Client,
}

impl EnaHttpClient {
    pub fn new() -> Result<Self, KiraError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            USER_AGENT,
            HeaderValue::from_str(&format!("kira-bm/{}", env!("CARGO_PKG_VERSION")))
                .map_err(|err| KiraError::Filesystem(err.to_string()))?,
        );
        let client = Client::builder()
            .default_headers(headers)
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(Self { client })
    }

    fn stream_to_file(&self, url: &str, destination: &Path) -> Result<(), KiraError> {
        let full = if url.starts_with("http") {
            url.to_string()
        } else {
            format!("https://{}", url)
        };
        let mut response = send_with_retries(|| self.client.get(&full), KiraError::Filesystem)?;
        if !response.status().is_success() {
            return Err(KiraError::Filesystem(format!(
                "ENA returned status {} for {}",
                response.status().as_u16(),
                url
            )));
        }
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        let file =
            File::create(destination).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut writer = BufWriter::new(file);
        std::io::copy(&mut response, &mut writer)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(())
    }
}

impl EnaClient for EnaHttpClient {
    fn list_fastq_urls(&self, id: &SrrId) -> Result<EnaRunReport, KiraError> {
        let url = build_query_url(
            ENA_FILEREPORT,
            &[
                ("accession", id.as_str()),
                ("result", "read_run"),
                ("fields", "run_accession,fastq_ftp,fastq_md5,fastq_bytes"),
                ("format", "tsv"),
            ],
        );
        let response = self
            .client
            .get(&url)
            .send()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if !response.status().is_success() {
            return Err(KiraError::Filesystem(format!(
                "ENA returned status {}",
                response.status().as_u16()
            )));
        }
        let text = response
            .text()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut lines = text.lines();
        lines.next();
        let row = lines
            .next()
            .ok_or_else(|| KiraError::Filesystem(format!("ENA: no rows for {}", id)))?;
        let cols: Vec<&str> = row.split('\t').collect();
        if cols.len() < 4 {
            return Err(KiraError::Filesystem("ENA: malformed report".to_string()));
        }
        let run_accession = cols[0].to_string();
        let fastq_urls: Vec<String> = cols[1]
            .split(';')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let md5: Vec<String> = cols[2]
            .split(';')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let bytes: Vec<u64> = cols[3]
            .split(';')
            .filter_map(|s| s.trim().parse::<u64>().ok())
            .collect();
        Ok(EnaRunReport {
            run_accession,
            fastq_urls,
            md5,
            bytes,
        })
    }

    fn download_fastq(
        &self,
        id: &SrrId,
        destination_dir: &Path,
    ) -> Result<Vec<PathBuf>, KiraError> {
        std::fs::create_dir_all(destination_dir)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let report = self.list_fastq_urls(id)?;
        if report.fastq_urls.is_empty() {
            return Err(KiraError::Filesystem(format!(
                "ENA: no fastq files for {}",
                id
            )));
        }
        let mut out = Vec::new();
        for url in &report.fastq_urls {
            let name = url.rsplit('/').next().unwrap_or("reads.fastq.gz");
            let dest = destination_dir.join(name);
            self.stream_to_file(url, &dest)?;
            out.push(dest);
        }
        Ok(out)
    }
}
