use std::path::Path;
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};
use serde_json::Value;

use crate::error::KiraError;
use crate::utils::{DownloadOptions, download_file, provider_status_error, send_with_retries};

const INTERPRO_API: &str = "https://www.ebi.ac.uk/interpro/api";
const INTERPRO_WWWAPI: &str = "https://www.ebi.ac.uk/interpro/wwwapi";
const PROVIDER: &str = "InterPro";

pub trait PfamClient: Send + Sync {
    fn fetch_entry(&self, pfam_id: &str) -> Result<Value, KiraError>;
    /// Writes `<id>.json` (entry record) and, when available, `<id>.hmm.gz`
    /// (profile HMM for hmmsearch/hmmscan) into `destination_dir`.
    /// Returns the file names written.
    fn download_entry(
        &self,
        pfam_id: &str,
        destination_dir: &Path,
    ) -> Result<Vec<String>, KiraError>;
}

#[derive(Clone)]
pub struct PfamHttpClient {
    client: Client,
}

impl PfamHttpClient {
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

    pub(crate) fn entry_url(pfam_id: &str) -> String {
        format!("{INTERPRO_API}/entry/pfam/{pfam_id}?format=json")
    }

    pub(crate) fn hmm_url(pfam_id: &str) -> String {
        format!("{INTERPRO_WWWAPI}/entry/pfam/{pfam_id}?annotation=hmm")
    }
}

impl PfamClient for PfamHttpClient {
    fn fetch_entry(&self, pfam_id: &str) -> Result<Value, KiraError> {
        let url = Self::entry_url(pfam_id);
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
        response.json().map_err(|err| KiraError::Provider {
            provider: PROVIDER.to_string(),
            message: err.to_string(),
        })
    }

    fn download_entry(
        &self,
        pfam_id: &str,
        destination_dir: &Path,
    ) -> Result<Vec<String>, KiraError> {
        let payload = self.fetch_entry(pfam_id)?;
        std::fs::create_dir_all(destination_dir)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let json_name = format!("{pfam_id}.json");
        let bytes = serde_json::to_vec_pretty(&payload)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        std::fs::write(destination_dir.join(&json_name), bytes)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut written = vec![json_name];

        let hmm_name = format!("{pfam_id}.hmm.gz");
        match download_file(
            &self.client,
            &Self::hmm_url(pfam_id),
            &destination_dir.join(&hmm_name),
            &DownloadOptions::default(),
        ) {
            Ok(_) => written.push(hmm_name),
            Err(KiraError::Download(msg)) if msg.contains("HTTP 404") => {}
            Err(KiraError::Download(msg)) => {
                return Err(KiraError::Provider {
                    provider: PROVIDER.to_string(),
                    message: msg,
                });
            }
            Err(other) => return Err(other),
        }
        Ok(written)
    }
}
