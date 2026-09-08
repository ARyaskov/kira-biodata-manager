use std::path::Path;
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};
use serde::{Deserialize, Serialize};

use crate::error::KiraError;
use crate::utils::{DownloadOptions, download_file, provider_status_error, send_with_retries};

const ENSEMBL_REST: &str = "https://rest.ensembl.org";
const ENSEMBL_FTP: &str = "https://ftp.ensembl.org/pub";
const PROVIDER: &str = "Ensembl";

/// Which DNA FASTA flavour was fetched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FastaVariant {
    /// Chromosomes + unplaced scaffolds, no alt haplotypes/patches (preferred
    /// for alignment; Ensembl only publishes it for large genomes).
    PrimaryAssembly,
    /// Everything, including haplotypes and patches.
    Toplevel,
}

impl FastaVariant {
    pub fn as_str(self) -> &'static str {
        match self {
            FastaVariant::PrimaryAssembly => "primary_assembly",
            FastaVariant::Toplevel => "toplevel",
        }
    }
}

pub trait EnsemblClient: Send + Sync {
    fn species_info(&self, species: &str) -> Result<EnsemblSpecies, KiraError>;
    /// Downloads the DNA FASTA (`primary_assembly` when available, otherwise
    /// `toplevel`) and reports which one was used.
    fn download_genome_fasta(
        &self,
        species: &str,
        info: &EnsemblSpecies,
        release: u32,
        destination: &Path,
    ) -> Result<FastaVariant, KiraError>;
    fn download_gtf(
        &self,
        species: &str,
        info: &EnsemblSpecies,
        release: u32,
        destination: &Path,
    ) -> Result<(), KiraError>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnsemblSpecies {
    /// Coordinate system name used in FTP file names (`GRCh38`, `GRCm39`).
    pub assembly: String,
    /// Full assembly name (`GRCh38.p14`).
    pub assembly_name: String,
    pub assembly_accession: Option<String>,
    pub display_name: String,
    pub taxon_id: u64,
}

#[derive(Clone)]
pub struct EnsemblHttpClient {
    client: Client,
}

impl EnsemblHttpClient {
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

    fn stream_to_file(&self, url: &str, destination: &Path) -> Result<(), KiraError> {
        download_file(&self.client, url, destination, &DownloadOptions::default())
            .map(|_| ())
            .map_err(|err| match err {
                KiraError::Download(msg) => KiraError::Provider {
                    provider: PROVIDER.to_string(),
                    message: msg,
                },
                other => other,
            })
    }

    fn exists(&self, url: &str) -> Result<bool, KiraError> {
        let response = send_with_retries(
            || self.client.head(url),
            |m| KiraError::Provider {
                provider: PROVIDER.to_string(),
                message: m,
            },
        )?;
        Ok(response.status().is_success())
    }
}

pub fn fasta_url(species: &str, assembly: &str, release: u32, variant: FastaVariant) -> String {
    format!(
        "{ENSEMBL_FTP}/release-{release}/fasta/{}/dna/{}.{}.dna.{}.fa.gz",
        species.to_ascii_lowercase(),
        capitalize_species(species),
        assembly,
        variant.as_str(),
    )
}

pub fn gtf_url(species: &str, assembly: &str, release: u32) -> String {
    format!(
        "{ENSEMBL_FTP}/release-{release}/gtf/{}/{}.{}.{}.gtf.gz",
        species.to_ascii_lowercase(),
        capitalize_species(species),
        assembly,
        release,
    )
}

impl EnsemblClient for EnsemblHttpClient {
    fn species_info(&self, species: &str) -> Result<EnsemblSpecies, KiraError> {
        let url = format!("{ENSEMBL_REST}/info/assembly/{species}?content-type=application/json");
        let response = send_with_retries(
            || self.client.get(&url),
            |m| KiraError::Provider {
                provider: PROVIDER.to_string(),
                message: m,
            },
        )?;
        if !response.status().is_success() {
            return Err(provider_status_error(PROVIDER, response));
        }
        let payload: serde_json::Value = response.json().map_err(|err| KiraError::Provider {
            provider: PROVIDER.to_string(),
            message: err.to_string(),
        })?;
        let assembly_name = payload
            .get("assembly_name")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string();
        // FTP file names use the coordinate-system version (GRCh38), not the
        // patched assembly name (GRCh38.p14).
        let assembly = payload
            .get("default_coord_system_version")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| assembly_name.clone());
        let assembly_accession = payload
            .get("assembly_accession")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let display_name = payload
            .get("display_name")
            .and_then(|v| v.as_str())
            .unwrap_or(species)
            .to_string();
        let taxon_id = payload
            .get("taxon_id")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        Ok(EnsemblSpecies {
            assembly,
            assembly_name,
            assembly_accession,
            display_name,
            taxon_id,
        })
    }

    fn download_genome_fasta(
        &self,
        species: &str,
        info: &EnsemblSpecies,
        release: u32,
        destination: &Path,
    ) -> Result<FastaVariant, KiraError> {
        let primary = fasta_url(
            species,
            &info.assembly,
            release,
            FastaVariant::PrimaryAssembly,
        );
        if self.exists(&primary)? {
            self.stream_to_file(&primary, destination)?;
            return Ok(FastaVariant::PrimaryAssembly);
        }
        let toplevel = fasta_url(species, &info.assembly, release, FastaVariant::Toplevel);
        self.stream_to_file(&toplevel, destination)?;
        Ok(FastaVariant::Toplevel)
    }

    fn download_gtf(
        &self,
        species: &str,
        info: &EnsemblSpecies,
        release: u32,
        destination: &Path,
    ) -> Result<(), KiraError> {
        self.stream_to_file(&gtf_url(species, &info.assembly, release), destination)
    }
}

pub fn capitalize_species(species: &str) -> String {
    let mut chars = species.chars();
    match chars.next() {
        Some(c) => c.to_ascii_uppercase().to_string() + chars.as_str(),
        None => String::new(),
    }
}
