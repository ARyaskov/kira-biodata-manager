use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read};
use std::path::Path;
use std::time::Duration;

use flate2::read::MultiGzDecoder;
use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};

use crate::domain::GeoSeriesAccession;
use crate::error::KiraError;
use crate::utils::{DownloadOptions, download_file, send_with_retries};

pub trait GeoClient: Send + Sync {
    /// Downloads the family SOFT record and writes it *decompressed* to
    /// `destination` (the file can be large, so it is never held in memory).
    fn fetch_soft(
        &self,
        accession: &GeoSeriesAccession,
        destination: &Path,
    ) -> Result<(), KiraError>;
    fn download_url(&self, url: &str, destination: &Path) -> Result<(), KiraError>;
}

#[derive(Clone)]
pub struct GeoHttpClient {
    client: Client,
}

impl GeoHttpClient {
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
            .map_err(|err| KiraError::GeoHttp(err.to_string()))?;
        Ok(Self { client })
    }

    pub(crate) fn soft_url(accession: &GeoSeriesAccession) -> String {
        let prefix = geo_series_prefix(accession);
        format!(
            "https://ftp.ncbi.nlm.nih.gov/geo/series/{prefix}/{acc}/soft/{acc}_family.soft.gz",
            acc = accession.as_str()
        )
    }

    pub fn normalize_url(url: &str) -> String {
        if let Some(rest) = url.strip_prefix("ftp://ftp.ncbi.nlm.nih.gov/") {
            return format!("https://ftp.ncbi.nlm.nih.gov/{}", rest);
        }
        url.to_string()
    }
}

impl GeoClient for GeoHttpClient {
    fn fetch_soft(
        &self,
        accession: &GeoSeriesAccession,
        destination: &Path,
    ) -> Result<(), KiraError> {
        let url = Self::soft_url(accession);
        let response = send_with_retries(|| self.client.get(&url), KiraError::GeoHttp)?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let message = response
                .text()
                .unwrap_or_else(|_| "GEO request failed".to_string());
            return Err(KiraError::GeoStatus { status, message });
        }
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        let mut decoder = MultiGzDecoder::new(response);
        let file =
            File::create(destination).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut writer = BufWriter::new(file);
        std::io::copy(&mut decoder, &mut writer)
            .map_err(|err| KiraError::GeoHttp(format!("{url}: {err}")))?;
        Ok(())
    }

    fn download_url(&self, url: &str, destination: &Path) -> Result<(), KiraError> {
        let url = Self::normalize_url(url);
        download_file(&self.client, &url, destination, &DownloadOptions::default())
            .map(|_| ())
            .map_err(|err| match err {
                KiraError::Download(msg) => KiraError::GeoHttp(msg),
                other => other,
            })
    }
}

/// Supplementary files and organism extracted from a family SOFT record.
#[derive(Debug, Clone, Default)]
pub struct SoftSummary {
    pub organism: Option<String>,
    /// `!Series_supplementary_file` URLs.
    pub series_files: Vec<String>,
    /// `(GSM accession, URL)` for every `!Sample_supplementary_file`.
    pub sample_files: Vec<(String, String)>,
}

impl SoftSummary {
    pub fn all_urls(&self) -> Vec<String> {
        let mut urls = self.series_files.clone();
        urls.extend(self.sample_files.iter().map(|(_, u)| u.clone()));
        urls.sort();
        urls.dedup();
        urls
    }

    pub fn sample_urls(&self) -> Vec<String> {
        let mut urls: Vec<String> = self.sample_files.iter().map(|(_, u)| u.clone()).collect();
        urls.sort();
        urls.dedup();
        urls
    }
}

pub fn parse_soft<R: BufRead>(reader: R) -> Result<SoftSummary, KiraError> {
    let mut summary = SoftSummary::default();
    let mut current_sample: Option<String> = None;
    for line in reader.split(b'\n') {
        let line = line.map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let line = String::from_utf8_lossy(&line);
        let line = line.trim_end_matches('\r');
        if let Some(rest) = line.strip_prefix("^SAMPLE") {
            current_sample = rest
                .split_once('=')
                .map(|(_, v)| v.trim().to_string())
                .filter(|v| !v.is_empty());
            continue;
        }
        if line.starts_with('^') {
            current_sample = None;
            continue;
        }
        if !line.starts_with('!') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let value = value.trim();
        if value.is_empty() || value == "NONE" {
            continue;
        }
        if key.starts_with("!Series_supplementary_file") {
            summary.series_files.push(value.to_string());
        } else if key.starts_with("!Sample_supplementary_file") {
            let sample = current_sample.clone().unwrap_or_default();
            summary.sample_files.push((sample, value.to_string()));
        } else if summary.organism.is_none()
            && (key == "!Series_organism_ch1"
                || key == "!Series_organism"
                || key == "!Sample_organism_ch1")
        {
            summary.organism = Some(value.to_string());
        }
    }
    summary.series_files.dedup();
    Ok(summary)
}

pub fn parse_soft_file(path: &Path) -> Result<SoftSummary, KiraError> {
    let file = File::open(path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    parse_soft(BufReader::with_capacity(256 * 1024, file))
}

pub fn parse_soft_text(text: &str) -> SoftSummary {
    parse_soft(text.as_bytes()).unwrap_or_default()
}

/// All supplementary file URLs (series and samples).
pub fn extract_supplementary_urls(soft_text: &str) -> Vec<String> {
    parse_soft_text(soft_text).all_urls()
}

pub fn extract_organism(soft_text: &str) -> Option<String> {
    parse_soft_text(soft_text).organism
}

pub fn geo_series_prefix(accession: &GeoSeriesAccession) -> String {
    let digits = accession.as_str().trim_start_matches("GSE");
    if digits.len() <= 3 {
        return "GSEnnn".to_string();
    }
    let head = &digits[..digits.len() - 3];
    format!("GSE{}nnn", head)
}

/// Reads a possibly gzipped text file fully (small files only).
pub fn read_text_maybe_gz(path: &Path) -> Result<String, KiraError> {
    let file = File::open(path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut text = String::new();
    if path.extension().is_some_and(|e| e == "gz") {
        MultiGzDecoder::new(file)
            .read_to_string(&mut text)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    } else {
        BufReader::new(file)
            .read_to_string(&mut text)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    Ok(text)
}
