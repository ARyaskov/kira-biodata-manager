use std::fs::File;
use std::io::BufWriter;
use std::path::Path;
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};
use serde_json::Value;

use crate::error::KiraError;
use crate::utils::send_with_retries;

const INTERPRO_API: &str = "https://www.ebi.ac.uk/interpro/api";

pub trait PfamClient: Send + Sync {
    fn fetch_entry(&self, pfam_id: &str) -> Result<Value, KiraError>;
    fn download_entry(&self, pfam_id: &str, destination: &Path) -> Result<(), KiraError>;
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
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(Self { client })
    }

    fn entry_url(pfam_id: &str) -> String {
        format!("{INTERPRO_API}/entry/pfam/{pfam_id}?format=json")
    }
}

impl PfamClient for PfamHttpClient {
    fn fetch_entry(&self, pfam_id: &str) -> Result<Value, KiraError> {
        let url = Self::entry_url(pfam_id);
        let response = send_with_retries(|| self.client.get(&url), KiraError::Filesystem)?;
        if !response.status().is_success() {
            return Err(KiraError::Filesystem(format!(
                "InterPro returned status {}",
                response.status().as_u16()
            )));
        }
        response
            .json()
            .map_err(|err| KiraError::Filesystem(err.to_string()))
    }

    fn download_entry(&self, pfam_id: &str, destination: &Path) -> Result<(), KiraError> {
        let payload = self.fetch_entry(pfam_id)?;
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        let bytes = serde_json::to_vec_pretty(&payload)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let file =
            File::create(destination).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut writer = BufWriter::new(file);
        use std::io::Write;
        writer
            .write_all(&bytes)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(())
    }
}
