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
    fn species_info_for_release(
        &self,
        species: &str,
        _release: u32,
    ) -> Result<EnsemblSpecies, KiraError> {
        self.species_info(species)
    }
    /// Downloads the DNA FASTA (`primary_assembly` when available, otherwise
    /// `toplevel`) and reports which one was used.
    fn download_genome_fasta(
        &self,
        species: &str,
        info: &EnsemblSpecies,
        release: u32,
        destination: &Path,
    ) -> Result<FastaVariant, KiraError>;
    fn download_toplevel(
        &self,
        species: &str,
        info: &EnsemblSpecies,
        release: u32,
        destination: &Path,
    ) -> Result<(), KiraError> {
        match self.download_genome_fasta(species, info, release, destination)? {
            FastaVariant::Toplevel => Ok(()),
            FastaVariant::PrimaryAssembly => Err(KiraError::Provider {
                provider: PROVIDER.to_owned(),
                message: "provider cannot supply a toplevel reference".to_owned(),
            }),
        }
    }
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
        if response.status().is_success() {
            Ok(true)
        } else if response.status() == reqwest::StatusCode::NOT_FOUND {
            Ok(false)
        } else {
            Err(provider_status_error(PROVIDER, response))
        }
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

fn assembly_from_gtf_listing(
    listing: &str,
    species: &str,
    release: u32,
) -> Result<String, KiraError> {
    let prefix = format!("{}.", capitalize_species(species));
    let suffix = format!(".{release}.gtf.gz");
    let links = regex::Regex::new(r#"href=["']([^"'<>]+)["']"#).expect("valid href pattern");
    let matches: std::collections::BTreeSet<_> = links
        .captures_iter(listing)
        .filter_map(|link| {
            let filename = link.get(1)?.as_str().rsplit('/').next()?;
            let assembly = filename.strip_prefix(&prefix)?.strip_suffix(&suffix)?;
            (!assembly.is_empty()
                && !assembly.starts_with("abinitio.")
                && !assembly.ends_with(".abinitio")
                && !assembly.starts_with("chr.")
                && !assembly.ends_with(".chr"))
            .then_some(assembly)
        })
        .collect();
    if matches.len() != 1 {
        return Err(KiraError::Provider {
            provider: PROVIDER.to_owned(),
            message: format!(
                "expected one annotated assembly for {species} in release {release}, found {matches:?}"
            ),
        });
    }
    Ok(matches.into_iter().next().unwrap().to_owned())
}

impl EnsemblClient for EnsemblHttpClient {
    fn species_info_for_release(
        &self,
        species: &str,
        release: u32,
    ) -> Result<EnsemblSpecies, KiraError> {
        let url = format!("{ENSEMBL_FTP}/release-{release}/gtf/{species}/");
        let response = send_with_retries(
            || self.client.get(&url),
            |message| KiraError::Provider {
                provider: PROVIDER.to_owned(),
                message,
            },
        )?;
        if !response.status().is_success() {
            return Err(provider_status_error(PROVIDER, response));
        }
        let listing = response.text().map_err(|err| KiraError::Provider {
            provider: PROVIDER.to_owned(),
            message: err.to_string(),
        })?;
        let assembly = assembly_from_gtf_listing(&listing, species, release)?;
        Ok(EnsemblSpecies {
            assembly_name: assembly.clone(),
            assembly,
            assembly_accession: None,
            display_name: species.to_owned(),
            taxon_id: 0,
        })
    }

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

    fn download_toplevel(
        &self,
        species: &str,
        info: &EnsemblSpecies,
        release: u32,
        destination: &Path,
    ) -> Result<(), KiraError> {
        let url = fasta_url(species, &info.assembly, release, FastaVariant::Toplevel);
        self.stream_to_file(&url, destination)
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

pub(crate) fn gtf_assembly_accession(gtf: &Path) -> Result<Option<String>, KiraError> {
    let mut reader = crate::bio::open_text_reader(gtf)?;
    let mut line = String::new();
    while reader
        .read_line(&mut line)
        .map_err(|err| KiraError::Filesystem(err.to_string()))?
        != 0
    {
        if let Some(value) = line.strip_prefix("#!genome-build-accession") {
            let accession = value.trim().trim_start_matches("NCBI:");
            return Ok((!accession.is_empty()).then(|| accession.to_owned()));
        }
        if !line.starts_with('#') && !line.trim().is_empty() {
            break;
        }
        line.clear();
    }
    Ok(None)
}

/// GTF identifiers are matched exactly against the first token of each FASTA header.
pub(crate) fn missing_annotated_sequence(
    fasta: &Path,
    gtf: &Path,
) -> Result<Option<String>, KiraError> {
    let io_error = |err: std::io::Error| KiraError::Filesystem(err.to_string());
    let mut fasta = crate::bio::open_text_reader(fasta)?;
    let mut gtf = crate::bio::open_text_reader(gtf)?;
    let mut seen = std::collections::HashSet::new();
    let mut line = Vec::new();
    while fasta.read_until(b'\n', &mut line).map_err(io_error)? != 0 {
        if let Some(header) = line.strip_prefix(b">")
            && let Some(id) = header.split(|byte| byte.is_ascii_whitespace()).next()
        {
            seen.insert(id.to_vec());
        }
        line.clear();
    }
    while gtf.read_until(b'\n', &mut line).map_err(io_error)? != 0 {
        if !line.starts_with(b"#")
            && let Some(tab) = line.iter().position(|&byte| byte == b'\t')
            && !seen.contains(&line[..tab])
        {
            return Ok(Some(String::from_utf8_lossy(&line[..tab]).into_owned()));
        }
        line.clear();
    }
    Ok(None)
}

pub fn capitalize_species(species: &str) -> String {
    let mut chars = species.chars();
    match chars.next() {
        Some(c) => c.to_ascii_uppercase().to_string() + chars.as_str(),
        None => String::new(),
    }
}

#[cfg(test)]
mod release_tests {
    use super::*;

    #[test]
    fn gtf_sequences_must_exist_in_fasta() {
        let temp = tempfile::tempdir().unwrap();
        let fasta = temp.path().join("test.fa");
        let gtf = temp.path().join("test.gtf");
        std::fs::write(&fasta, b">1 description\nACGT\n>2\nAGCT\n").unwrap();
        std::fs::write(
            &gtf,
            b"#!genome-build-accession NCBI:GCA_000000001.1\n1\tsource\tgene\t1\t4\t.\t+\t.\tgene_id \"g\";\n",
        )
        .unwrap();
        assert_eq!(
            gtf_assembly_accession(&gtf).unwrap().as_deref(),
            Some("GCA_000000001.1"),
        );
        assert!(missing_annotated_sequence(&fasta, &gtf).unwrap().is_none());
        std::fs::write(&gtf, b"chr1\tsource\tgene\t1\t4\t.\t+\t.\tgene_id \"g\";\n").unwrap();
        assert_eq!(
            missing_annotated_sequence(&fasta, &gtf).unwrap().as_deref(),
            Some("chr1")
        );
    }

    #[test]
    fn archive_picks_the_requested_release_and_whole_assembly() {
        let listing = r#"
            <a href="Mus_musculus.GRCm39.113.gtf.gz">current</a>
            <a href="Mus_musculus.GRCm38.102.chr.gtf.gz">chromosomes</a>
            <a href="Mus_musculus.GRCm38.102.gtf.gz">archive</a>
        "#;
        assert_eq!(
            assembly_from_gtf_listing(listing, "mus_musculus", 102).unwrap(),
            "GRCm38"
        );
        assert!(assembly_from_gtf_listing(listing, "mus_musculus", 101).is_err());
    }
}
