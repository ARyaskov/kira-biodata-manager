use std::path::Path;
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::UniprotId;
use crate::error::KiraError;
use crate::utils::{DownloadOptions, download_file, provider_status_error, send_with_retries};

const AFDB_API: &str = "https://alphafold.ebi.ac.uk/api/prediction";
const PROVIDER: &str = "AlphaFold DB";

/// One predicted model (a fragment for long proteins) as described by the
/// AlphaFold DB prediction API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlphafoldModel {
    /// e.g. `AF-P69905-F1`
    pub model_entity_id: String,
    pub version: u32,
    pub sequence_start: Option<u64>,
    pub sequence_end: Option<u64>,
    pub plddt_mean: Option<f64>,
    pub model_created_date: Option<String>,
    pub cif_url: Option<String>,
    pub bcif_url: Option<String>,
    pub pdb_url: Option<String>,
    pub pae_url: Option<String>,
}

pub trait AlphafoldClient: Send + Sync {
    /// All models (fragments) available for an accession.
    fn fetch_models(&self, id: &UniprotId) -> Result<Vec<AlphafoldModel>, KiraError>;
    fn download(&self, url: &str, destination: &Path) -> Result<(), KiraError>;
}

#[derive(Clone)]
pub struct AlphafoldHttpClient {
    client: Client,
}

impl AlphafoldHttpClient {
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

    pub fn api_url(id: &UniprotId) -> String {
        format!("{AFDB_API}/{}", id.base())
    }
}

pub fn parse_prediction_response(payload: &Value) -> Vec<AlphafoldModel> {
    let Some(items) = payload.as_array() else {
        return Vec::new();
    };
    let str_field = |v: &Value, key: &str| v.get(key).and_then(|x| x.as_str()).map(str::to_string);
    let mut models: Vec<AlphafoldModel> = items
        .iter()
        .filter_map(|item| {
            let model_entity_id =
                str_field(item, "modelEntityId").or_else(|| str_field(item, "entryId"))?;
            let version = item
                .get("latestVersion")
                .and_then(|v| v.as_u64())
                .or_else(|| item.get("modelVersion").and_then(|v| v.as_u64()))
                .unwrap_or(0) as u32;
            Some(AlphafoldModel {
                model_entity_id,
                version,
                sequence_start: item.get("sequenceStart").and_then(|v| v.as_u64()),
                sequence_end: item.get("sequenceEnd").and_then(|v| v.as_u64()),
                plddt_mean: item.get("globalMetricValue").and_then(|v| v.as_f64()),
                model_created_date: str_field(item, "modelCreatedDate"),
                cif_url: str_field(item, "cifUrl"),
                bcif_url: str_field(item, "bcifUrl"),
                pdb_url: str_field(item, "pdbUrl"),
                pae_url: str_field(item, "paeDocUrl"),
            })
        })
        .collect();
    models.sort_by(|a, b| a.model_entity_id.cmp(&b.model_entity_id));
    models
}

impl AlphafoldClient for AlphafoldHttpClient {
    fn fetch_models(&self, id: &UniprotId) -> Result<Vec<AlphafoldModel>, KiraError> {
        let url = Self::api_url(id);
        let response = send_with_retries(
            || self.client.get(&url),
            |m| KiraError::Provider {
                provider: PROVIDER.to_string(),
                message: m,
            },
        )?;
        if response.status().as_u16() == 404 {
            return Ok(Vec::new());
        }
        if !response.status().is_success() {
            return Err(provider_status_error(PROVIDER, response));
        }
        let payload: Value = response.json().map_err(|err| KiraError::Provider {
            provider: PROVIDER.to_string(),
            message: err.to_string(),
        })?;
        Ok(parse_prediction_response(&payload))
    }

    fn download(&self, url: &str, destination: &Path) -> Result<(), KiraError> {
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
}
