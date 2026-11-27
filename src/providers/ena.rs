use std::path::{Path, PathBuf};
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};
use serde::Serialize;

use crate::domain::SrrId;
use crate::error::KiraError;
use crate::utils::{
    DownloadOptions, build_query_url, download_file, provider_status_error, send_with_retries,
};

const ENA_FILEREPORT: &str = "https://www.ebi.ac.uk/ena/portal/api/filereport";
const PROVIDER: &str = "ENA";

pub trait EnaClient: Send + Sync {
    /// FASTQ files ENA has for a run. Empty `files` means ENA has no FASTQ
    /// mirror for it (fall back to the SRA Toolkit).
    fn list_fastq(&self, id: &SrrId) -> Result<EnaRunReport, KiraError>;
    /// Downloads every FASTQ of the run (verified with ENA's MD5 and size).
    fn download_fastq(&self, id: &SrrId, destination_dir: &Path)
    -> Result<Vec<PathBuf>, KiraError>;

    fn download_report(
        &self,
        id: &SrrId,
        _report: &EnaRunReport,
        destination_dir: &Path,
    ) -> Result<Vec<PathBuf>, KiraError> {
        self.download_fastq(id, destination_dir)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct EnaFastqFile {
    pub url: String,
    pub md5: Option<String>,
    pub bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct EnaRunReport {
    pub run_accession: String,
    pub files: Vec<EnaFastqFile>,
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
            .connect_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|err| KiraError::Provider {
                provider: PROVIDER.to_string(),
                message: err.to_string(),
            })?;
        Ok(Self { client })
    }
}

/// Parses the TSV returned by the ENA portal `filereport` endpoint.
pub fn parse_filereport(text: &str, id: &SrrId) -> Result<EnaRunReport, KiraError> {
    let mut lines = text.lines();
    let header: Vec<&str> = lines.next().unwrap_or("").split('\t').collect();
    let idx = |name: &str| header.iter().position(|h| *h == name);
    let (Some(i_run), Some(i_ftp)) = (idx("run_accession"), idx("fastq_ftp")) else {
        return Err(KiraError::Provider {
            provider: PROVIDER.to_string(),
            message: "malformed filereport header".to_string(),
        });
    };
    let i_md5 = idx("fastq_md5");
    let i_bytes = idx("fastq_bytes");

    let Some(row) = lines.find(|l| !l.trim().is_empty()) else {
        return Ok(EnaRunReport {
            run_accession: id.as_str().to_string(),
            files: Vec::new(),
        });
    };
    let cols: Vec<&str> = row.split('\t').collect();
    let col = |i: Option<usize>| i.and_then(|i| cols.get(i)).map(|s| s.trim()).unwrap_or("");
    let split = |s: &str| -> Vec<String> {
        s.split(';')
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect()
    };
    let urls = split(col(Some(i_ftp)));
    let md5s = split(col(i_md5));
    let sizes = split(col(i_bytes));
    let files = urls
        .into_iter()
        .enumerate()
        .map(|(i, url)| EnaFastqFile {
            url: if url.starts_with("http://") || url.starts_with("https://") {
                url
            } else {
                format!("https://{url}")
            },
            md5: md5s.get(i).cloned(),
            bytes: sizes.get(i).and_then(|s| s.parse().ok()),
        })
        .collect();
    Ok(EnaRunReport {
        run_accession: col(Some(i_run)).to_string(),
        files,
    })
}

impl EnaClient for EnaHttpClient {
    fn list_fastq(&self, id: &SrrId) -> Result<EnaRunReport, KiraError> {
        let url = build_query_url(
            ENA_FILEREPORT,
            &[
                ("accession", id.as_str()),
                ("result", "read_run"),
                ("fields", "run_accession,fastq_ftp,fastq_md5,fastq_bytes"),
                ("format", "tsv"),
            ],
        );
        let response = send_with_retries(
            || self.client.get(&url),
            |m| KiraError::Provider {
                provider: PROVIDER.to_string(),
                message: m,
            },
        )?;
        if response.status().as_u16() == 404 {
            return Ok(EnaRunReport {
                run_accession: id.as_str().to_string(),
                files: Vec::new(),
            });
        }
        if !response.status().is_success() {
            return Err(provider_status_error(PROVIDER, response));
        }
        let text = response.text().map_err(|err| KiraError::Provider {
            provider: PROVIDER.to_string(),
            message: err.to_string(),
        })?;
        parse_filereport(&text, id)
    }

    fn download_fastq(
        &self,
        id: &SrrId,
        destination_dir: &Path,
    ) -> Result<Vec<PathBuf>, KiraError> {
        let report = self.list_fastq(id)?;
        self.download_report(id, &report, destination_dir)
    }

    fn download_report(
        &self,
        id: &SrrId,
        report: &EnaRunReport,
        destination_dir: &Path,
    ) -> Result<Vec<PathBuf>, KiraError> {
        std::fs::create_dir_all(destination_dir)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if report.files.is_empty() {
            return Err(KiraError::Provider {
                provider: PROVIDER.to_string(),
                message: format!("no FASTQ files for {id}"),
            });
        }
        let mut out = Vec::new();
        for file in &report.files {
            let name = file.url.rsplit('/').next().unwrap_or("reads.fastq.gz");
            let dest = destination_dir.join(name);
            let options = DownloadOptions {
                expected_md5: file.md5.clone(),
                expected_size: file.bytes,
            };
            download_file(&self.client, &file.url, &dest, &options).map_err(|err| match err {
                KiraError::Download(msg) => KiraError::Provider {
                    provider: PROVIDER.to_string(),
                    message: msg,
                },
                other => other,
            })?;
            out.push(dest);
        }
        Ok(out)
    }
}
