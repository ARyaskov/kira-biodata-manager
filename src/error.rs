use std::path::PathBuf;

use miette::Diagnostic;
use thiserror::Error;

#[derive(Debug, Error, Diagnostic)]
pub enum KiraError {
    #[error("invalid dataset specifier: {0}")]
    InvalidSpecifier(String),

    #[error("invalid protein id: {0}")]
    InvalidProteinId(String),

    #[error("invalid genome accession: {0}")]
    InvalidGenomeAccession(String),

    #[error("invalid SRR accession: {0}")]
    InvalidSrrId(String),

    #[error("invalid UniProt accession: {0}")]
    InvalidUniprotId(String),

    #[error("invalid DOI: {0}")]
    InvalidDoi(String),

    #[error("invalid GEO series accession: {0}")]
    InvalidExpressionAccession(String),

    #[error("missing config file kira-bm.json in current directory")]
    MissingConfig,

    #[error("failed to read config file at {0}")]
    ConfigRead(PathBuf),

    #[error("NCBI request failed: {0}")]
    NcbiHttp(String),

    #[error("NCBI returned status {status}: {message}")]
    NcbiStatus { status: u16, message: String },

    #[error("RCSB request failed: {0}")]
    RcsbHttp(String),

    #[error("RCSB returned status {status}: {message}")]
    RcsbStatus { status: u16, message: String },

    #[error("Crossref request failed: {0}")]
    CrossrefHttp(String),

    #[error("Crossref returned status {status}: {message}")]
    CrossrefStatus { status: u16, message: String },

    #[error("GEO request failed: {0}")]
    GeoHttp(String),

    #[error("GEO returned status {status}: {message}")]
    GeoStatus { status: u16, message: String },

    #[error("{0}")]
    GeoResolution(String),

    #[error("knowledge base request failed: {0}")]
    KnowledgeHttp(String),

    #[error("knowledge base returned status {status}: {message}")]
    KnowledgeStatus { status: u16, message: String },

    /// Generic HTTP failure for providers without a dedicated variant
    /// (AlphaFold, Ensembl, ENA, InterPro/Pfam, E-utilities).
    #[error("{provider} request failed: {message}")]
    Provider { provider: String, message: String },

    #[error("{provider} returned status {status}: {message}")]
    ProviderStatus {
        provider: String,
        status: u16,
        message: String,
    },

    #[error("download failed: {0}")]
    Download(String),

    #[error("integrity check failed: {0}")]
    Integrity(String),

    #[error("dataset not found locally: {0}")]
    DatasetNotFound(String),

    #[error("failed to parse JSON config: {0}")]
    ConfigParse(String),

    #[error("filesystem error: {0}")]
    Filesystem(String),

    #[error("invalid include value: {0}")]
    InvalidInclude(String),

    #[error("invalid format for dataset type: {0}")]
    InvalidFormat(String),

    #[error("required tool not found: {0}")]
    MissingTool(String),

    #[error("sra conversion failed: {0}")]
    SrrConversion(String),

    #[error("uniprot request failed: {0}")]
    UniprotHttp(String),

    #[error("uniprot returned status {status}: {message}")]
    UniprotStatus { status: u16, message: String },

    #[error("{0}")]
    DoiResolution(String),

    #[error("protein format not supported by NCBI MMDB: {0}")]
    UnsupportedProteinFormat(String),

    #[error("invalid Pfam id: {0}")]
    InvalidPfamId(String),

    #[error("invalid Ensembl species: {0}")]
    InvalidEnsemblSpecies(String),

    #[error("invalid knowledge base specifier: {0}")]
    InvalidKnowledgeSpecifier(String),

    #[error("verify failed: {0}")]
    VerifyFailed(String),

    #[error("conversion not representable: {0}")]
    Conversion(String),

    #[error("io error: {0}")]
    Io(String),

    #[error("{0} dataset(s) failed to fetch (see items with action=error)")]
    PartialFailure(usize),
}

impl KiraError {
    /// Errors caused by remote services or missing external tools.
    pub fn is_network_or_tool(&self) -> bool {
        matches!(
            self,
            KiraError::NcbiHttp(_)
                | KiraError::NcbiStatus { .. }
                | KiraError::RcsbHttp(_)
                | KiraError::RcsbStatus { .. }
                | KiraError::UniprotHttp(_)
                | KiraError::UniprotStatus { .. }
                | KiraError::CrossrefHttp(_)
                | KiraError::CrossrefStatus { .. }
                | KiraError::GeoHttp(_)
                | KiraError::GeoStatus { .. }
                | KiraError::KnowledgeHttp(_)
                | KiraError::KnowledgeStatus { .. }
                | KiraError::Provider { .. }
                | KiraError::ProviderStatus { .. }
                | KiraError::Download(_)
                | KiraError::Integrity(_)
                | KiraError::MissingTool(_)
                | KiraError::SrrConversion(_)
                | KiraError::PartialFailure(_)
        )
    }
}
