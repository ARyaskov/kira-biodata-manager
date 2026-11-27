use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use md5::{Digest as _, Md5};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::blocking::{Client, RequestBuilder, Response};
use reqwest::header::{
    ACCEPT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, ETAG, IF_RANGE, RANGE, RETRY_AFTER,
};
use url::Url;

use crate::error::KiraError;
use crate::settings::Settings;

const URL_FRAGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// Maximum attempts for a single HTTP request (initial + retries).
pub const MAX_ATTEMPTS: usize = 5;
const BASE_DELAY_MS: u64 = 500;
const MAX_DELAY_MS: u64 = 15_000;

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
    matches!(status, 408 | 425 | 429 | 500 | 502 | 503 | 504)
}

pub fn is_retryable_error(err: &reqwest::Error) -> bool {
    err.is_timeout() || err.is_connect() || err.is_request() || err.is_body() || err.is_decode()
}

/// Number of parallel downloads (`KIRA_BM_DOWNLOAD_JOBS`, default 4).
pub fn download_jobs() -> usize {
    std::env::var("KIRA_BM_DOWNLOAD_JOBS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(4)
        .min(32)
}

/// Delay to wait before the next attempt: honours `Retry-After` when present,
/// otherwise exponential backoff with a little jitter.
pub fn backoff_delay(attempt: usize, retry_after: Option<Duration>) -> Duration {
    if let Some(d) = retry_after {
        return d.min(Duration::from_secs(120));
    }
    let exp = BASE_DELAY_MS.saturating_mul(1u64 << attempt.min(6));
    let jitter = (std::process::id() as u64 ^ (attempt as u64 * 7919)) % 200;
    Duration::from_millis(exp.min(MAX_DELAY_MS) + jitter)
}

pub fn retry_after_header(response: &Response) -> Option<Duration> {
    response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
}

/// Sends a request, retrying transient failures (connection errors, timeouts,
/// 429/5xx) with backoff. Returns the last response even if its status is not
/// successful so callers can produce a precise error.
pub fn send_with_retries<F, E>(mut make_req: F, on_err: E) -> Result<Response, KiraError>
where
    F: FnMut() -> RequestBuilder,
    E: Fn(String) -> KiraError,
{
    let mut attempt = 0usize;
    loop {
        match make_req().send() {
            Ok(resp) => {
                let status = resp.status().as_u16();
                if attempt + 1 < MAX_ATTEMPTS && is_retryable_status(status) {
                    thread::sleep(backoff_delay(attempt, retry_after_header(&resp)));
                    attempt += 1;
                    continue;
                }
                return Ok(resp);
            }
            Err(err) => {
                if attempt + 1 < MAX_ATTEMPTS && is_retryable_error(&err) {
                    thread::sleep(backoff_delay(attempt, None));
                    attempt += 1;
                    continue;
                }
                return Err(on_err(err.to_string()));
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct DownloadOptions {
    /// Expected MD5 hex digest (verified after download).
    pub expected_md5: Option<String>,
    /// Expected size in bytes (verified after download).
    pub expected_size: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct DownloadReport {
    pub url: String,
    pub bytes: u64,
    pub md5: Option<String>,
    pub resumed: bool,
}

fn part_path(destination: &Path) -> PathBuf {
    let name = destination
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "download".to_string());
    destination.with_file_name(format!("{name}.kira-part"))
}

fn content_length(response: &Response) -> Option<u64> {
    response
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
}

fn content_range(response: &Response) -> Option<(u64, u64, u64)> {
    let range = response.headers().get(CONTENT_RANGE)?.to_str().ok()?;
    let (span, total) = range.strip_prefix("bytes ")?.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    let (start, end, total) = (start.parse().ok()?, end.parse().ok()?, total.parse().ok()?);
    (start <= end && end < total).then_some((start, end, total))
}

/// Downloads `url` to `destination` atomically (via a `.kira-part` file).
///
/// * applies user mirrors from settings,
/// * retries transient failures with backoff and `Retry-After`,
/// * resumes interrupted transfers with HTTP `Range` when the server allows it,
/// * verifies `Content-Length`/`Content-Range` and an optional MD5.
pub fn download_file(
    client: &Client,
    url: &str,
    destination: &Path,
    options: &DownloadOptions,
) -> Result<DownloadReport, KiraError> {
    let url = Settings::global().apply_mirror(url);
    if let Some(parent) = destination.parent() {
        std::fs::create_dir_all(parent).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    let part = part_path(destination);
    let mut attempt = 0usize;
    let mut validator = None;
    let mut representation_size = None;

    loop {
        let resume_from = if validator.is_some() {
            std::fs::metadata(&part).map(|m| m.len()).unwrap_or(0)
        } else {
            0
        };
        let mut request = client.get(&url).header(ACCEPT_ENCODING, "identity");
        if let Some(etag) = &validator
            && resume_from > 0
        {
            request = request
                .header(RANGE, format!("bytes={resume_from}-"))
                .header(IF_RANGE, etag);
        }
        let response = match request.send() {
            Ok(r) => r,
            Err(err) => {
                if attempt + 1 < MAX_ATTEMPTS && is_retryable_error(&err) {
                    thread::sleep(backoff_delay(attempt, None));
                    attempt += 1;
                    continue;
                }
                return Err(KiraError::Download(format!("{url}: {err}")));
            }
        };
        let status = response.status().as_u16();

        if is_retryable_status(status) {
            if attempt + 1 < MAX_ATTEMPTS {
                thread::sleep(backoff_delay(attempt, retry_after_header(&response)));
                attempt += 1;
                continue;
            }
            return Err(KiraError::Download(format!("{url}: HTTP {status}")));
        }
        if status == 416 {
            // Range not satisfiable: the partial file is stale, start over.
            let _ = std::fs::remove_file(&part);
            validator = None;
            representation_size = None;
            if attempt + 1 < MAX_ATTEMPTS {
                attempt += 1;
                continue;
            }
            return Err(KiraError::Download(format!("{url}: HTTP 416")));
        }
        if !matches!(status, 200 | 206) {
            return Err(KiraError::Download(format!("{url}: HTTP {status}")));
        }

        let length = content_length(&response);
        let response_validator = response.headers().get(ETAG).filter(|etag| {
            let bytes = etag.as_bytes();
            bytes.len() >= 2 && bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"'
        });
        let append = status == 206;
        let (expected_total, expected_body) = if append {
            let Some((start, end, total)) =
                content_range(&response).filter(|(start, end, total)| {
                    resume_from > 0
                        && *start == resume_from
                        && response
                            .headers()
                            .get(ETAG)
                            .is_none_or(|etag| Some(etag) == validator.as_ref())
                        && representation_size.is_none_or(|size| size == *total)
                        && length.is_none_or(|length| length == end - start + 1)
                })
            else {
                return Err(KiraError::Integrity(format!(
                    "{url}: invalid resumed response"
                )));
            };
            (Some(total), Some(end - start + 1))
        } else {
            validator = response_validator.cloned();
            (length, length)
        };
        representation_size = expected_total;
        if let (Some(expected), Some(actual)) = (options.expected_size, expected_total)
            && expected != actual
        {
            return Err(KiraError::Integrity(format!(
                "{url}: provider expected {expected} bytes, HTTP advertised {actual}"
            )));
        }

        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .append(append)
            .truncate(!append)
            .open(&part)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut writer = BufWriter::with_capacity(256 * 1024, file);
        let mut response = response;
        let copied = std::io::copy(&mut response, &mut writer);
        let flushed = std::io::Write::flush(&mut writer);
        drop(writer);
        match (copied, flushed) {
            (Ok(bytes), Ok(())) => {
                if expected_body.is_some_and(|expected| expected != bytes) {
                    return Err(KiraError::Integrity(format!(
                        "{url}: response body length mismatch"
                    )));
                }
            }
            (Err(err), _) | (_, Err(err)) => {
                if attempt + 1 < MAX_ATTEMPTS {
                    thread::sleep(backoff_delay(attempt, None));
                    attempt += 1;
                    continue;
                }
                return Err(KiraError::Download(format!("{url}: {err}")));
            }
        }

        let size = std::fs::metadata(&part)
            .map(|m| m.len())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if let Some(total) = options.expected_size.or(expected_total)
            && size != total
        {
            if size < total && attempt + 1 < MAX_ATTEMPTS {
                // Short read: resume from where we stopped.
                attempt += 1;
                continue;
            }
            let _ = std::fs::remove_file(&part);
            return Err(KiraError::Integrity(format!(
                "{url}: size mismatch (expected {total} bytes, got {size})"
            )));
        }

        let md5 = if let Some(expected) = &options.expected_md5 {
            let actual = md5_file(&part)?;
            if !actual.eq_ignore_ascii_case(expected.trim()) {
                let _ = std::fs::remove_file(&part);
                return Err(KiraError::Integrity(format!(
                    "{url}: md5 mismatch (expected {expected}, got {actual})"
                )));
            }
            Some(actual)
        } else {
            None
        };

        std::fs::rename(&part, destination)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        return Ok(DownloadReport {
            url,
            bytes: size,
            md5,
            resumed: append,
        });
    }
}

pub fn md5_file(path: &Path) -> Result<String, KiraError> {
    let file = File::open(path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut reader = BufReader::with_capacity(256 * 1024, file);
    let mut hasher = Md5::new();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = reader
            .read(&mut buf)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Convenience for providers: builds a `Provider` error for a failed status.
pub fn provider_status_error(provider: &str, response: Response) -> KiraError {
    let status = response.status().as_u16();
    let message = response
        .text()
        .ok()
        .map(|t| t.chars().take(300).collect::<String>())
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_else(|| "request failed".to_string());
    KiraError::ProviderStatus {
        provider: provider.to_string(),
        status,
        message,
    }
}
