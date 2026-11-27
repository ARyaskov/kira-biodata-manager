use std::io::Read;
use std::path::Path;
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};

use crate::domain::{GenomeAccession, ProteinFormat, ProteinId};
use crate::error::KiraError;
use crate::utils::{DownloadOptions, append_query_multi, download_file};

#[derive(Debug, Clone, Copy)]
pub struct DownloadInfo {
    pub is_zip: bool,
}

pub trait NcbiClient: Send + Sync {
    fn download_protein(
        &self,
        id: &ProteinId,
        format: ProteinFormat,
        destination: &Path,
    ) -> Result<DownloadInfo, KiraError>;
    fn download_genome(
        &self,
        accession: &GenomeAccession,
        include: &[String],
        destination: &Path,
    ) -> Result<DownloadInfo, KiraError>;
}

#[derive(Clone)]
pub struct NcbiHttpClient {
    client: Client,
}

/// `NCBI_API_KEY` when set and non-empty.
pub fn ncbi_api_key() -> Option<String> {
    std::env::var("NCBI_API_KEY")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

impl NcbiHttpClient {
    pub fn new() -> Result<Self, KiraError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            USER_AGENT,
            HeaderValue::from_str(&format!("kira-bm/{}", env!("CARGO_PKG_VERSION")))
                .map_err(|err| KiraError::Filesystem(err.to_string()))?,
        );
        headers.insert("X-Datasets-Client", HeaderValue::from_static("kira-bm"));
        headers.insert(
            "X-Datasets-Client-Version",
            HeaderValue::from_str(env!("CARGO_PKG_VERSION"))
                .map_err(|err| KiraError::Filesystem(err.to_string()))?,
        );
        headers.insert(
            "X-Datasets-Client-OS",
            HeaderValue::from_str(std::env::consts::OS)
                .map_err(|err| KiraError::Filesystem(err.to_string()))?,
        );
        headers.insert(
            "X-Datasets-Client-Arch",
            HeaderValue::from_str(std::env::consts::ARCH)
                .map_err(|err| KiraError::Filesystem(err.to_string()))?,
        );

        if let Some(api_key) = ncbi_api_key() {
            headers.insert(
                "api-key",
                HeaderValue::from_str(&api_key)
                    .map_err(|err| KiraError::Filesystem(err.to_string()))?,
            );
        }

        let client = Client::builder()
            .default_headers(headers)
            .connect_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|err| KiraError::NcbiHttp(err.to_string()))?;

        Ok(Self { client })
    }
}

fn looks_like_zip(path: &Path) -> bool {
    let mut magic = [0u8; 4];
    std::fs::File::open(path)
        .and_then(|mut f| f.read_exact(&mut magic))
        .map(|_| magic == [0x50, 0x4B, 0x03, 0x04])
        .unwrap_or(false)
}

impl NcbiClient for NcbiHttpClient {
    fn download_protein(
        &self,
        _id: &ProteinId,
        _format: ProteinFormat,
        _destination: &Path,
    ) -> Result<DownloadInfo, KiraError> {
        Err(KiraError::UnsupportedProteinFormat(
            "protein structures are routed to RCSB in this release".to_string(),
        ))
    }

    fn download_genome(
        &self,
        accession: &GenomeAccession,
        include: &[String],
        destination: &Path,
    ) -> Result<DownloadInfo, KiraError> {
        let url = genome_package_url(accession, include)?;
        download_file(&self.client, &url, destination, &DownloadOptions::default()).map_err(
            |err| match err {
                KiraError::Download(msg) => KiraError::NcbiHttp(msg),
                other => other,
            },
        )?;
        Ok(DownloadInfo {
            is_zip: looks_like_zip(destination),
        })
    }
}

pub(crate) fn genome_package_url(
    accession: &GenomeAccession,
    include: &[String],
) -> Result<String, KiraError> {
    let url =
        format!("https://api.ncbi.nlm.nih.gov/datasets/v2/genome/accession/{accession}/download");
    Ok(append_query_multi(
        &url,
        "include_annotation_type",
        &map_genome_include(include)?,
    ))
}

pub fn map_genome_include(include: &[String]) -> Result<Vec<String>, KiraError> {
    if include.is_empty() {
        return Ok(Vec::new());
    }
    let mut mapped = Vec::with_capacity(include.len());
    for item in include {
        let value = match item.as_str() {
            "genome" => "GENOME_FASTA",
            "gff3" => "GENOME_GFF",
            "gbff" => "GENOME_GBFF",
            "gtf" => "GENOME_GTF",
            "rna" => "RNA_FASTA",
            "protein" => "PROT_FASTA",
            "cds" => "CDS_FASTA",
            "seq-report" => "SEQUENCE_REPORT",
            "default" => "DEFAULT",
            other => {
                return Err(KiraError::InvalidInclude(other.to_string()));
            }
        };
        mapped.push(value.to_string());
    }
    Ok(mapped)
}
