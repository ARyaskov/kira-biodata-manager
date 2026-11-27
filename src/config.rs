use std::fs;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::domain::{
    DatasetSpecifier, Doi, EnsemblSpecies, GenomeAccession, GeoSeriesAccession, PfamId,
    ProteinFormat, ProteinId, SrrFormat, SrrId, UniprotId,
};
use crate::error::KiraError;

/// `kira-bm.json`. Unknown keys are rejected so that typos (or dataset types
/// not supported by this version) never get silently ignored.
#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub schema_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub proteins: Vec<ProteinEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub genomes: Vec<GenomeEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub srr: Vec<SrrEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub uniprot: Vec<UniprotEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub doi: Vec<DoiEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expression: Vec<IdEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expression10x: Vec<IdEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alphafold: Vec<IdEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ensembl: Vec<IdEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pfam: Vec<IdEntry>,
    /// Knowledge bases: `go`, `go@YYYY-MM-DD`, `kegg`, `reactome`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub knowledge: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ProteinEntry {
    Shorthand(String),
    Detailed(ProteinEntryObject),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ProteinEntryObject {
    pub id: String,
    #[serde(default)]
    pub format: Option<ProteinFormat>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum GenomeEntry {
    Shorthand(String),
    Detailed(GenomeEntryObject),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct GenomeEntryObject {
    pub accession: String,
    #[serde(default)]
    pub include: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum UniprotEntry {
    Shorthand(String),
    Detailed(UniprotEntryObject),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct UniprotEntryObject {
    pub id: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum DoiEntry {
    Shorthand(String),
    Detailed(DoiEntryObject),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DoiEntryObject {
    pub id: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum SrrEntry {
    Shorthand(String),
    Detailed(SrrEntryObject),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SrrEntryObject {
    pub id: String,
    #[serde(default)]
    pub format: Option<SrrFormat>,
    #[serde(default)]
    pub paired: Option<bool>,
}

/// Generic entry for dataset types without extra options.
#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum IdEntry {
    Shorthand(String),
    Detailed(IdEntryObject),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct IdEntryObject {
    pub id: String,
}

impl IdEntry {
    pub fn id(&self) -> &str {
        match self {
            IdEntry::Shorthand(v) => v,
            IdEntry::Detailed(obj) => &obj.id,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProteinRequest {
    pub id: ProteinId,
    pub format: ProteinFormat,
}

#[derive(Debug, Clone)]
pub struct GenomeRequest {
    pub accession: GenomeAccession,
    pub include: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct SrrRequest {
    pub id: SrrId,
    pub format: SrrFormat,
    pub paired: bool,
}

#[derive(Debug, Clone)]
pub struct UniprotRequest {
    pub id: UniprotId,
}

#[derive(Debug, Clone)]
pub struct DoiRequest {
    pub id: Doi,
}

#[derive(Debug, Clone, Default)]
pub struct ResolvedConfig {
    pub schema_version: u32,
    pub proteins: Vec<ProteinRequest>,
    pub genomes: Vec<GenomeRequest>,
    pub srr: Vec<SrrRequest>,
    pub uniprot: Vec<UniprotRequest>,
    pub doi: Vec<DoiRequest>,
    pub expression: Vec<GeoSeriesAccession>,
    pub expression10x: Vec<GeoSeriesAccession>,
    pub alphafold: Vec<UniprotId>,
    pub ensembl: Vec<EnsemblSpecies>,
    pub pfam: Vec<PfamId>,
    pub knowledge: Vec<DatasetSpecifier>,
}

#[derive(Debug, Clone)]
pub(crate) struct DatasetRequest {
    pub specifier: DatasetSpecifier,
    pub protein_format: ProteinFormat,
    pub srr_format: SrrFormat,
    pub srr_paired: bool,
    pub genome_include: Option<Vec<String>>,
}

impl From<DatasetSpecifier> for DatasetRequest {
    fn from(specifier: DatasetSpecifier) -> Self {
        Self {
            specifier,
            protein_format: ProteinFormat::Cif,
            srr_format: SrrFormat::Fastq,
            srr_paired: false,
            genome_include: None,
        }
    }
}

impl DatasetRequest {
    pub fn format(&self) -> Option<String> {
        match self.specifier {
            DatasetSpecifier::Protein(_) => Some(self.protein_format.to_string()),
            DatasetSpecifier::Srr(_) => Some(self.srr_format.to_string()),
            DatasetSpecifier::Genome(_) => Some(genome_include_variant(&normalize_include(
                self.genome_include
                    .clone()
                    .unwrap_or_else(default_genome_include),
            ))),
            _ => None,
        }
    }
}

impl ResolvedConfig {
    /// Every dataset requested by the config, in fetch order.
    pub fn specifiers(&self) -> Vec<DatasetSpecifier> {
        self.requests()
            .into_iter()
            .map(|request| request.specifier)
            .collect()
    }

    pub(crate) fn requests(&self) -> Vec<DatasetRequest> {
        let mut requests = Vec::new();
        requests.extend(self.proteins.iter().map(|entry| DatasetRequest {
            protein_format: entry.format,
            ..DatasetSpecifier::Protein(entry.id.clone()).into()
        }));
        requests.extend(self.genomes.iter().map(|entry| DatasetRequest {
            genome_include: Some(entry.include.clone()),
            ..DatasetSpecifier::Genome(entry.accession.clone()).into()
        }));
        requests.extend(self.srr.iter().map(|entry| DatasetRequest {
            srr_format: entry.format,
            srr_paired: entry.paired,
            ..DatasetSpecifier::Srr(entry.id.clone()).into()
        }));
        requests.extend(
            self.uniprot
                .iter()
                .map(|entry| DatasetSpecifier::Uniprot(entry.id.clone()))
                .chain(
                    self.expression
                        .iter()
                        .cloned()
                        .map(DatasetSpecifier::Expression),
                )
                .chain(
                    self.expression10x
                        .iter()
                        .cloned()
                        .map(DatasetSpecifier::Expression10x),
                )
                .chain(
                    self.alphafold
                        .iter()
                        .cloned()
                        .map(DatasetSpecifier::Alphafold),
                )
                .chain(self.ensembl.iter().cloned().map(DatasetSpecifier::Ensembl))
                .chain(self.pfam.iter().cloned().map(DatasetSpecifier::Pfam))
                .chain(self.knowledge.iter().cloned())
                .chain(
                    self.doi
                        .iter()
                        .map(|entry| DatasetSpecifier::Doi(entry.id.clone())),
                )
                .map(DatasetRequest::from),
        );
        requests
    }
}

pub struct ConfigLoader;

impl ConfigLoader {
    pub fn resolve(path: Option<&str>) -> Result<ResolvedConfig, KiraError> {
        let config_path = match path {
            Some(path) => PathBuf::from(path),
            None => PathBuf::from("kira-bm.json"),
        };

        if path.is_none() && !config_path.exists() {
            return Err(KiraError::MissingConfig);
        }

        let content = fs::read_to_string(&config_path)
            .map_err(|_| KiraError::ConfigRead(config_path.clone()))?;
        let config: Config = serde_json::from_str(&content)
            .map_err(|err| KiraError::ConfigParse(err.to_string()))?;

        Self::resolve_config(config)
    }

    pub fn resolve_config(config: Config) -> Result<ResolvedConfig, KiraError> {
        let schema_version = config.schema_version.unwrap_or(1);

        let proteins = config
            .proteins
            .into_iter()
            .map(|entry| match entry {
                ProteinEntry::Shorthand(value) => Ok(ProteinRequest {
                    id: value.parse()?,
                    format: ProteinFormat::Cif,
                }),
                ProteinEntry::Detailed(obj) => Ok(ProteinRequest {
                    id: obj.id.parse()?,
                    format: obj.format.unwrap_or(ProteinFormat::Cif),
                }),
            })
            .collect::<Result<Vec<_>, KiraError>>()?;

        let genomes = config
            .genomes
            .into_iter()
            .map(|entry| match entry {
                GenomeEntry::Shorthand(value) => Ok(GenomeRequest {
                    accession: value.parse()?,
                    include: default_genome_include(),
                }),
                GenomeEntry::Detailed(obj) => Ok(GenomeRequest {
                    accession: obj.accession.parse()?,
                    include: normalize_include(obj.include.unwrap_or_else(default_genome_include)),
                }),
            })
            .collect::<Result<Vec<_>, KiraError>>()?;

        let srr = config
            .srr
            .into_iter()
            .map(|entry| match entry {
                SrrEntry::Shorthand(value) => Ok(SrrRequest {
                    id: value.parse()?,
                    format: SrrFormat::Fastq,
                    paired: false,
                }),
                SrrEntry::Detailed(obj) => Ok(SrrRequest {
                    id: obj.id.parse()?,
                    format: obj.format.unwrap_or(SrrFormat::Fastq),
                    paired: obj.paired.unwrap_or(false),
                }),
            })
            .collect::<Result<Vec<_>, KiraError>>()?;

        let uniprot = config
            .uniprot
            .into_iter()
            .map(|entry| match entry {
                UniprotEntry::Shorthand(value) => Ok(UniprotRequest { id: value.parse()? }),
                UniprotEntry::Detailed(obj) => Ok(UniprotRequest {
                    id: obj.id.parse()?,
                }),
            })
            .collect::<Result<Vec<_>, KiraError>>()?;

        let doi = config
            .doi
            .into_iter()
            .map(|entry| match entry {
                DoiEntry::Shorthand(value) => Ok(DoiRequest { id: value.parse()? }),
                DoiEntry::Detailed(obj) => Ok(DoiRequest {
                    id: obj.id.parse()?,
                }),
            })
            .collect::<Result<Vec<_>, KiraError>>()?;

        let expression = parse_ids::<GeoSeriesAccession>(&config.expression)?;
        let expression10x = parse_ids::<GeoSeriesAccession>(&config.expression10x)?;
        let alphafold = parse_ids::<UniprotId>(&config.alphafold)?;
        let ensembl = parse_ids::<EnsemblSpecies>(&config.ensembl)?;
        let pfam = parse_ids::<PfamId>(&config.pfam)?;
        let knowledge = config
            .knowledge
            .iter()
            .map(|name| {
                let spec: DatasetSpecifier = name.parse()?;
                match spec {
                    DatasetSpecifier::Go(_)
                    | DatasetSpecifier::Kegg
                    | DatasetSpecifier::Reactome => Ok(spec),
                    _ => Err(KiraError::InvalidKnowledgeSpecifier(name.clone())),
                }
            })
            .collect::<Result<Vec<_>, KiraError>>()?;

        Ok(ResolvedConfig {
            schema_version,
            proteins,
            genomes,
            srr,
            uniprot,
            doi,
            expression,
            expression10x,
            alphafold,
            ensembl,
            pfam,
            knowledge,
        })
    }
}

fn parse_ids<T: std::str::FromStr<Err = KiraError>>(
    entries: &[IdEntry],
) -> Result<Vec<T>, KiraError> {
    entries.iter().map(|e| e.id().parse::<T>()).collect()
}

pub fn default_genome_include() -> Vec<String> {
    vec![
        "genome".to_string(),
        "gff3".to_string(),
        "protein".to_string(),
        "seq-report".to_string(),
    ]
}

/// Sorted, de-duplicated include list (used as part of the cache identity).
pub fn normalize_include(mut include: Vec<String>) -> Vec<String> {
    include
        .iter_mut()
        .for_each(|s| *s = s.trim().to_ascii_lowercase());
    include.sort();
    include.dedup();
    include
}

/// Artifact format identifier for a normalized NCBI include set.
pub(crate) fn genome_include_variant(include: &[String]) -> String {
    format!(
        "include-{}",
        crate::hashing::sha256_bytes(include.join("\0").as_bytes())
    )
}
