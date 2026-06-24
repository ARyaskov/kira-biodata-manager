use std::fs::File;
use std::io::BufWriter;
use std::path::Path;
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};
use serde::{Deserialize, Serialize};

use crate::error::KiraError;
use crate::utils::send_with_retries;

const ENSEMBL_REST: &str = "https://rest.ensembl.org";

pub trait EnsemblClient: Send + Sync {
    fn species_info(&self, species: &str) -> Result<EnsemblSpecies, KiraError>;
    fn download_genome_fasta(
        &self,
        species: &str,
        release: u32,
        destination: &Path,
    ) -> Result<(), KiraError>;
    fn download_gtf(
        &self,
        species: &str,
        release: u32,
        destination: &Path,
    ) -> Result<(), KiraError>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnsemblSpecies {
    pub assembly: String,
    pub release: u32,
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
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(Self { client })
    }

    fn stream_to_file(&self, url: &str, destination: &Path) -> Result<(), KiraError> {
        let mut response = send_with_retries(|| self.client.get(url), KiraError::Filesystem)?;
        if !response.status().is_success() {
            return Err(KiraError::Filesystem(format!(
                "Ensembl returned status {} for {}",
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

impl EnsemblClient for EnsemblHttpClient {
    fn species_info(&self, species: &str) -> Result<EnsemblSpecies, KiraError> {
        let url = format!("{ENSEMBL_REST}/info/assembly/{species}?content-type=application/json");
        let response = self
            .client
            .get(&url)
            .send()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if !response.status().is_success() {
            return Err(KiraError::Filesystem(format!(
                "Ensembl returned status {}",
                response.status().as_u16()
            )));
        }
        let payload: serde_json::Value = response
            .json()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let assembly = payload
            .get("assembly_name")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string();
        let release: u32 = payload
            .get("default_coord_system_version")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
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
            release,
            display_name,
            taxon_id,
        })
    }

    fn download_genome_fasta(
        &self,
        species: &str,
        release: u32,
        destination: &Path,
    ) -> Result<(), KiraError> {
        let info = self.species_info(species)?;
        let url = format!(
            "https://ftp.ensembl.org/pub/release-{}/fasta/{}/dna/{}.{}.dna.toplevel.fa.gz",
            release,
            species.to_ascii_lowercase(),
            capitalize_species(species),
            info.assembly,
        );
        self.stream_to_file(&url, destination)
    }

    fn download_gtf(
        &self,
        species: &str,
        release: u32,
        destination: &Path,
    ) -> Result<(), KiraError> {
        let info = self.species_info(species)?;
        let url = format!(
            "https://ftp.ensembl.org/pub/release-{}/gtf/{}/{}.{}.{}.gtf.gz",
            release,
            species.to_ascii_lowercase(),
            capitalize_species(species),
            info.assembly,
            release,
        );
        self.stream_to_file(&url, destination)
    }
}

fn capitalize_species(species: &str) -> String {
    let mut chars = species.chars();
    match chars.next() {
        Some(c) => c.to_ascii_uppercase().to_string() + chars.as_str(),
        None => String::new(),
    }
}
