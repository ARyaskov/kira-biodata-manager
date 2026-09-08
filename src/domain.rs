use std::fmt;
use std::str::FromStr;
use std::sync::LazyLock;

use clap::ValueEnum;
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::error::KiraError;

static UNIPROT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^(?:[OPQ][0-9][A-Z0-9]{3}[0-9]|[A-NR-Z][0-9](?:[A-Z][A-Z0-9]{2}[0-9]){1,2})(?:-[0-9]+)?$",
    )
    .unwrap()
});

static EXTENDED_PDB_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^pdb_[0-9a-z]{8}$").unwrap());

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum ProteinFormat {
    Cif,
    Pdb,
    Bcif,
}

impl fmt::Display for ProteinFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProteinFormat::Cif => write!(f, "cif"),
            ProteinFormat::Pdb => write!(f, "pdb"),
            ProteinFormat::Bcif => write!(f, "bcif"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum SrrFormat {
    Fastq,
    Fasta,
}

impl fmt::Display for SrrFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SrrFormat::Fastq => write!(f, "fastq"),
            SrrFormat::Fasta => write!(f, "fasta"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum FetchFormat {
    Cif,
    Pdb,
    Bcif,
    Fastq,
    Fasta,
}

/// PDB entry identifier: classic 4-character id (`1LYZ`) or extended
/// wwPDB id (`pdb_00001lyz`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProteinId(String);

impl ProteinId {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_extended(&self) -> bool {
        self.0.starts_with("pdb_")
    }
}

impl fmt::Display for ProteinId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for ProteinId {
    type Err = KiraError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let trimmed = value.trim();
        let lower = trimmed.to_ascii_lowercase();
        if EXTENDED_PDB_RE.is_match(&lower) {
            return Ok(Self(lower));
        }
        let normalized = trimmed.to_uppercase();
        let is_valid = normalized.len() == 4
            && normalized.chars().all(|ch| ch.is_ascii_alphanumeric())
            && normalized
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit() && c != '0');
        if !is_valid {
            return Err(KiraError::InvalidProteinId(value.to_string()));
        }
        Ok(Self(normalized))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GenomeAccession(String);

impl GenomeAccession {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Assembly version suffix (`2` in `GCF_000005845.2`), if present.
    pub fn version(&self) -> Option<u32> {
        self.0.split_once('.').and_then(|(_, v)| v.parse().ok())
    }
}

/// SRA/ENA/DDBJ run accession (`SRR…`, `ERR…`, `DRR…`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SrrId(String);

impl SrrId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// UniProtKB accession, optionally with an isoform suffix (`P69905-2`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct UniprotId(String);

impl UniprotId {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Accession without isoform suffix.
    pub fn base(&self) -> &str {
        self.0.split('-').next().unwrap_or(&self.0)
    }

    pub fn is_isoform(&self) -> bool {
        self.0.contains('-')
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Doi(String);

impl Doi {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Doi {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for UniprotId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for UniprotId {
    type Err = KiraError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let normalized = value.trim().to_uppercase();
        if !UNIPROT_RE.is_match(&normalized) {
            return Err(KiraError::InvalidUniprotId(value.to_string()));
        }
        Ok(Self(normalized))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GeoSeriesAccession(String);

impl GeoSeriesAccession {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for GeoSeriesAccession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for SrrId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for SrrId {
    type Err = KiraError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let normalized = value.trim().to_uppercase();
        let has_prefix = ["SRR", "ERR", "DRR"]
            .iter()
            .any(|p| normalized.starts_with(p));
        let is_valid = has_prefix
            && normalized.len() > 3
            && normalized[3..].bytes().all(|b| b.is_ascii_digit());
        if !is_valid {
            return Err(KiraError::InvalidSrrId(value.to_string()));
        }
        Ok(Self(normalized))
    }
}

impl fmt::Display for GenomeAccession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for GenomeAccession {
    type Err = KiraError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let normalized = value.trim().to_uppercase();
        let has_prefix = normalized.starts_with("GCF_") || normalized.starts_with("GCA_");
        let (head, version) = match normalized.split_once('.') {
            Some((h, v)) => (h, Some(v)),
            None => (normalized.as_str(), None),
        };
        let digits = head.trim_start_matches("GCF_").trim_start_matches("GCA_");
        let has_numeric = digits.len() == 9 && digits.bytes().all(|b| b.is_ascii_digit());
        let version_ok =
            version.is_none_or(|v| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()));
        if !has_prefix || !has_numeric || !version_ok {
            return Err(KiraError::InvalidGenomeAccession(value.to_string()));
        }
        Ok(Self(normalized))
    }
}

impl FromStr for Doi {
    type Err = KiraError;

    /// Accepts bare DOIs as well as `doi:` / `https://doi.org/` forms.
    /// DOIs are case-insensitive, so the value is stored lowercased.
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut trimmed = value.trim();
        for prefix in [
            "https://doi.org/",
            "http://doi.org/",
            "https://dx.doi.org/",
            "http://dx.doi.org/",
            "doi.org/",
            "doi:",
            "DOI:",
        ] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                trimmed = rest.trim();
                break;
            }
        }
        if !(trimmed.starts_with("10.") && trimmed.contains('/')) {
            return Err(KiraError::InvalidDoi(value.to_string()));
        }
        Ok(Self(trimmed.to_lowercase()))
    }
}

impl FromStr for GeoSeriesAccession {
    type Err = KiraError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let normalized = value.trim().to_uppercase();
        let is_valid = normalized.starts_with("GSE")
            && normalized.len() > 3
            && normalized[3..].bytes().all(|b| b.is_ascii_digit());
        if !is_valid {
            return Err(KiraError::InvalidExpressionAccession(value.to_string()));
        }
        Ok(Self(normalized))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PfamId(String);

impl PfamId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PfamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for PfamId {
    type Err = KiraError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let normalized = value.trim().to_uppercase();
        let valid = normalized.starts_with("PF")
            && normalized.len() == 7
            && normalized[2..].bytes().all(|b| b.is_ascii_digit());
        if !valid {
            return Err(KiraError::InvalidPfamId(value.to_string()));
        }
        Ok(Self(normalized))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EnsemblSpecies {
    species: String,
    release: u32,
}

impl EnsemblSpecies {
    pub fn species(&self) -> &str {
        &self.species
    }

    pub fn release(&self) -> u32 {
        self.release
    }

    pub fn as_canonical(&self) -> String {
        format!("{}@{}", self.species, self.release)
    }
}

impl fmt::Display for EnsemblSpecies {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_canonical())
    }
}

impl FromStr for EnsemblSpecies {
    type Err = KiraError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let trimmed = value.trim();
        let (species, release) = match trimmed.split_once('@') {
            Some((s, r)) => (
                s.trim().to_ascii_lowercase(),
                r.trim()
                    .parse::<u32>()
                    .map_err(|_| KiraError::InvalidEnsemblSpecies(value.to_string()))?,
            ),
            None => (trimmed.to_ascii_lowercase(), 0),
        };
        let species_valid = !species.is_empty()
            && species
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b == b'_' || b.is_ascii_digit());
        if !species_valid {
            return Err(KiraError::InvalidEnsemblSpecies(value.to_string()));
        }
        Ok(Self { species, release })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatasetSpecifier {
    Protein(ProteinId),
    Genome(GenomeAccession),
    Srr(SrrId),
    Uniprot(UniprotId),
    Doi(Doi),
    Expression(GeoSeriesAccession),
    Expression10x(GeoSeriesAccession),
    Alphafold(UniprotId),
    Ensembl(EnsemblSpecies),
    Pfam(PfamId),
    /// Gene Ontology; `Some(release)` pins a dated release (`go@2024-01-17`).
    Go(Option<String>),
    Kegg,
    Reactome,
}

impl DatasetSpecifier {
    pub fn dataset_type(&self) -> &'static str {
        match self {
            DatasetSpecifier::Protein(_) => "protein",
            DatasetSpecifier::Genome(_) => "genome",
            DatasetSpecifier::Srr(_) => "srr",
            DatasetSpecifier::Uniprot(_) => "uniprot",
            DatasetSpecifier::Doi(_) => "doi",
            DatasetSpecifier::Expression(_) => "expression",
            DatasetSpecifier::Expression10x(_) => "expression10x",
            DatasetSpecifier::Alphafold(_) => "alphafold",
            DatasetSpecifier::Ensembl(_) => "ensembl",
            DatasetSpecifier::Pfam(_) => "pfam",
            DatasetSpecifier::Go(_) => "go",
            DatasetSpecifier::Kegg => "kegg",
            DatasetSpecifier::Reactome => "reactome",
        }
    }

    /// Canonical identifier used for store paths, metadata and lock keys.
    pub fn id(&self) -> String {
        match self {
            DatasetSpecifier::Protein(id) => id.as_str().to_string(),
            DatasetSpecifier::Genome(acc) => acc.as_str().to_string(),
            DatasetSpecifier::Srr(id) => id.as_str().to_string(),
            DatasetSpecifier::Uniprot(id) => id.as_str().to_string(),
            DatasetSpecifier::Doi(id) => id.as_str().to_string(),
            DatasetSpecifier::Expression(id) | DatasetSpecifier::Expression10x(id) => {
                id.as_str().to_string()
            }
            DatasetSpecifier::Alphafold(id) => id.as_str().to_string(),
            DatasetSpecifier::Ensembl(spec) => spec.as_canonical(),
            DatasetSpecifier::Pfam(id) => id.as_str().to_string(),
            DatasetSpecifier::Go(None) => "go".to_string(),
            DatasetSpecifier::Go(Some(release)) => format!("go@{release}"),
            DatasetSpecifier::Kegg => "kegg".to_string(),
            DatasetSpecifier::Reactome => "reactome".to_string(),
        }
    }

    pub fn resolve_registry(&self, _format: Option<ProteinFormat>) -> Registry {
        match self {
            DatasetSpecifier::Protein(_) => Registry::Rcsb,
            DatasetSpecifier::Genome(_) => Registry::Ncbi,
            DatasetSpecifier::Srr(_) => Registry::Ncbi,
            DatasetSpecifier::Uniprot(_) => Registry::Uniprot,
            DatasetSpecifier::Doi(_) => Registry::Doi,
            DatasetSpecifier::Expression(_) => Registry::Geo,
            DatasetSpecifier::Expression10x(_) => Registry::Geo,
            DatasetSpecifier::Alphafold(_) => Registry::Alphafold,
            DatasetSpecifier::Ensembl(_) => Registry::Ensembl,
            DatasetSpecifier::Pfam(_) => Registry::Pfam,
            DatasetSpecifier::Go(_) => Registry::Go,
            DatasetSpecifier::Kegg => Registry::Kegg,
            DatasetSpecifier::Reactome => Registry::Reactome,
        }
    }
}

impl fmt::Display for DatasetSpecifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DatasetSpecifier::Go(_) | DatasetSpecifier::Kegg | DatasetSpecifier::Reactome => {
                write!(f, "{}", self.id())
            }
            _ => write!(f, "{}:{}", self.dataset_type(), self.id()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Registry {
    Rcsb,
    Ncbi,
    Uniprot,
    Doi,
    Geo,
    Alphafold,
    Ensembl,
    Pfam,
    Go,
    Kegg,
    Reactome,
}

fn parse_go_release(value: &str) -> Result<Option<String>, KiraError> {
    match value.split_once('@') {
        None => Ok(None),
        Some((_, release)) => {
            let release = release.trim();
            let valid = release.len() == 10
                && release.bytes().enumerate().all(|(i, b)| {
                    if i == 4 || i == 7 {
                        b == b'-'
                    } else {
                        b.is_ascii_digit()
                    }
                });
            if !valid {
                return Err(KiraError::InvalidKnowledgeSpecifier(format!(
                    "{value} (expected go@YYYY-MM-DD)"
                )));
            }
            Ok(Some(release.to_string()))
        }
    }
}

impl FromStr for DatasetSpecifier {
    type Err = KiraError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let trimmed = value.trim();
        if let Some((kind, rest)) = trimmed.split_once(':') {
            return match kind.to_ascii_lowercase().as_str() {
                "protein" | "pdb" => Ok(DatasetSpecifier::Protein(rest.parse()?)),
                "genome" | "assembly" => Ok(DatasetSpecifier::Genome(rest.parse()?)),
                "srr" | "sra" | "run" => Ok(DatasetSpecifier::Srr(rest.parse()?)),
                "uniprot" => Ok(DatasetSpecifier::Uniprot(rest.parse()?)),
                "doi" => Ok(DatasetSpecifier::Doi(rest.parse()?)),
                "expression" => Ok(DatasetSpecifier::Expression(rest.parse()?)),
                "expression10x" => Ok(DatasetSpecifier::Expression10x(rest.parse()?)),
                "alphafold" => Ok(DatasetSpecifier::Alphafold(rest.parse()?)),
                "ensembl" => Ok(DatasetSpecifier::Ensembl(rest.parse()?)),
                "pfam" => Ok(DatasetSpecifier::Pfam(rest.parse()?)),
                _ => Err(KiraError::InvalidSpecifier(value.to_string())),
            };
        }
        let lower = trimmed.to_ascii_lowercase();
        if lower == "go" || lower.starts_with("go@") {
            return Ok(DatasetSpecifier::Go(parse_go_release(&lower)?));
        }
        match lower.as_str() {
            "kegg" => Ok(DatasetSpecifier::Kegg),
            "reactome" => Ok(DatasetSpecifier::Reactome),
            _ => Err(KiraError::InvalidSpecifier(value.to_string())),
        }
    }
}
