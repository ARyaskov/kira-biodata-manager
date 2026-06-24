use std::fs::OpenOptions;
use std::io::{BufWriter, Seek, SeekFrom};
use std::path::Path;
use std::thread;
use std::time::Duration;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::blocking::{Client, RequestBuilder, Response};
use reqwest::header::{CONTENT_RANGE, RANGE};
use url::Url;

use crate::error::KiraError;

const URL_FRAGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

pub fn encode_component(value: &str) -> String {
    utf8_percent_encode(value, URL_FRAGMENT).to_string()
}

pub fn build_query_url(base: &str, params: &[(&str, &str)]) -> String {
    if params.is_empty() {
        return base.to_string();
    }
    match Url::parse_with_params(base, params) {
        Ok(url) => url.to_string(),
        Err(_) => {
            let mut out = String::from(base);
            out.push('?');
            for (idx, (k, v)) in params.iter().enumerate() {
                if idx > 0 {
                    out.push('&');
                }
                out.push_str(&encode_component(k));
                out.push('=');
                out.push_str(&encode_component(v));
            }
            out
        }
    }
}

pub fn append_query_multi(base: &str, key: &str, values: &[String]) -> String {
    if values.is_empty() {
        return base.to_string();
    }
    let pairs: Vec<(&str, &str)> = values.iter().map(|v| (key, v.as_str())).collect();
    build_query_url(base, &pairs)
}

pub fn is_retryable_status(status: u16) -> bool {
    matches!(status, 429 | 500 | 502 | 503 | 504)
}

pub fn is_retryable_error(err: &reqwest::Error) -> bool {
    err.is_timeout() || err.is_connect() || err.is_request()
}

pub fn send_with_retries<F, E>(mut make_req: F, on_err: E) -> Result<Response, KiraError>
where
    F: FnMut() -> RequestBuilder,
    E: Fn(String) -> KiraError,
{
    const MAX_RETRIES: usize = 3;
    const BASE_DELAY_MS: u64 = 200;
    let mut attempt = 0usize;
    loop {
        match make_req().send() {
            Ok(resp) => {
                if attempt < MAX_RETRIES && is_retryable_status(resp.status().as_u16()) {
                    thread::sleep(Duration::from_millis(BASE_DELAY_MS * (attempt as u64 + 1)));
                    attempt += 1;
                    continue;
                }
                return Ok(resp);
            }
            Err(err) => {
                if attempt < MAX_RETRIES && is_retryable_error(&err) {
                    thread::sleep(Duration::from_millis(BASE_DELAY_MS * (attempt as u64 + 1)));
                    attempt += 1;
                    continue;
                }
                return Err(on_err(err.to_string()));
            }
        }
    }
}

pub fn download_to_file_resumable(
    client: &Client,
    url: &str,
    destination: &Path,
) -> Result<u64, KiraError> {
    if let Some(parent) = destination.parent() {
        std::fs::create_dir_all(parent).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    let part_path = destination.with_extension("kira-part");
    let resume_from = std::fs::metadata(&part_path).map(|m| m.len()).unwrap_or(0);

    let mut request = client.get(url);
    if resume_from > 0 {
        request = request.header(RANGE, format!("bytes={resume_from}-"));
    }
    let mut response = request
        .send()
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let status = response.status();
    if !status.is_success() && status.as_u16() != 206 {
        return Err(KiraError::Filesystem(format!(
            "download failed: HTTP {} for {}",
            status.as_u16(),
            url
        )));
    }
    let server_supports_range = status.as_u16() == 206
        && response
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .is_some();
    let append = server_supports_range && resume_from > 0;

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .append(append)
        .truncate(!append)
        .open(&part_path)
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    if append {
        file.seek(SeekFrom::End(0))
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    let mut writer = BufWriter::new(file);
    let bytes = std::io::copy(&mut response, &mut writer)
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    drop(writer);
    if destination.exists() {
        std::fs::remove_file(destination).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    std::fs::rename(&part_path, destination)
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    Ok(bytes + if append { resume_from } else { 0 })
}
