use std::fs::File;
use std::io::BufWriter;
use std::path::Path;
use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};

use crate::domain::UniprotId;
use crate::error::KiraError;
use crate::utils::send_with_retries;

pub trait AlphafoldClient: Send + Sync {
    fn download_model(
        &self,
        id: &UniprotId,
        version: u32,
        destination: &Path,
    ) -> Result<(), KiraError>;
    fn model_url(id: &UniprotId, version: u32) -> String
    where
        Self: Sized,
    {
        format!(
            "https://alphafold.ebi.ac.uk/files/AF-{}-F1-model_v{}.pdb",
            id.as_str(),
            version
        )
    }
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
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(Self { client })
    }

    pub fn default_version() -> u32 {
        4
    }
}

impl AlphafoldClient for AlphafoldHttpClient {
    fn download_model(
        &self,
        id: &UniprotId,
        version: u32,
        destination: &Path,
    ) -> Result<(), KiraError> {
        let url = Self::model_url(id, version);
        let mut response = send_with_retries(|| self.client.get(&url), KiraError::Filesystem)?;
        if !response.status().is_success() {
            return Err(KiraError::Filesystem(format!(
                "AlphaFold returned status {} for {}",
                response.status().as_u16(),
                id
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
