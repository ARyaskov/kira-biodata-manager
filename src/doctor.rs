use std::time::Duration;

use fs2::available_space;
use serde::Serialize;

use crate::error::KiraError;
use crate::srr::{SrrToolStatus, SystemSrrClient};
use crate::store::Store;

#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    pub checks: Vec<DoctorCheck>,
    pub ok: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct DoctorCheck {
    pub name: String,
    pub status: DoctorStatus,
    pub detail: String,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum DoctorStatus {
    Ok,
    Warn,
    Fail,
}

pub fn run_doctor(store: &Store) -> Result<DoctorReport, KiraError> {
    let checks = vec![
        check_project_dir(store),
        check_cache_dir(store),
        check_disk_space(store),
        check_sra_tools(),
        check_network("https://api.crossref.org", "Crossref"),
        check_network("https://rest.uniprot.org", "UniProt"),
        check_network("https://files.rcsb.org", "RCSB"),
        check_network("https://api.ncbi.nlm.nih.gov", "NCBI Datasets"),
        check_network("https://eutils.ncbi.nlm.nih.gov", "NCBI E-utilities"),
        check_network("https://ftp.ncbi.nlm.nih.gov", "NCBI FTP (GEO)"),
        check_network("https://www.ebi.ac.uk", "EBI (ENA/InterPro/AlphaFold)"),
        check_network("https://ftp.ensembl.org", "Ensembl FTP"),
        check_env_api_key(),
        check_link_mode(store),
    ];
    let ok = checks.iter().all(|c| c.status != DoctorStatus::Fail);
    Ok(DoctorReport { checks, ok })
}

fn check_project_dir(store: &Store) -> DoctorCheck {
    let path = store.project_root().as_std_path();
    if path.exists() {
        DoctorCheck {
            name: "project store".to_string(),
            status: DoctorStatus::Ok,
            detail: path.display().to_string(),
        }
    } else {
        DoctorCheck {
            name: "project store".to_string(),
            status: DoctorStatus::Warn,
            detail: format!("not initialized ({})", path.display()),
        }
    }
}

fn check_cache_dir(store: &Store) -> DoctorCheck {
    let path = store.cache_root().as_std_path();
    if path.exists() {
        DoctorCheck {
            name: "cache store".to_string(),
            status: DoctorStatus::Ok,
            detail: path.display().to_string(),
        }
    } else {
        DoctorCheck {
            name: "cache store".to_string(),
            status: DoctorStatus::Warn,
            detail: format!("not initialized ({})", path.display()),
        }
    }
}

fn check_disk_space(store: &Store) -> DoctorCheck {
    let target = if store.project_root().as_std_path().exists() {
        store.project_root().as_std_path().to_path_buf()
    } else if let Some(parent) = store.project_root().as_std_path().parent() {
        parent.to_path_buf()
    } else {
        std::path::PathBuf::from(".")
    };
    match available_space(&target) {
        Ok(bytes) => {
            let gb = bytes as f64 / 1024.0 / 1024.0 / 1024.0;
            let status = if gb < 1.0 {
                DoctorStatus::Fail
            } else if gb < 10.0 {
                DoctorStatus::Warn
            } else {
                DoctorStatus::Ok
            };
            DoctorCheck {
                name: "disk space".to_string(),
                status,
                detail: format!("{gb:.1} GB available at {}", target.display()),
            }
        }
        Err(err) => DoctorCheck {
            name: "disk space".to_string(),
            status: DoctorStatus::Warn,
            detail: err.to_string(),
        },
    }
}

fn check_sra_tools() -> DoctorCheck {
    let status = SystemSrrClient::new().tool_status();
    match status {
        SrrToolStatus::Ready => DoctorCheck {
            name: "sra toolkit".to_string(),
            status: DoctorStatus::Ok,
            detail: "prefetch/fasterq-dump available".to_string(),
        },
        SrrToolStatus::Missing { message } => DoctorCheck {
            name: "sra toolkit".to_string(),
            status: DoctorStatus::Warn,
            detail: format!(
                "{message} (only needed for srr: runs that ENA does not mirror as FASTQ)"
            ),
        },
    }
}

fn check_network(url: &str, name: &str) -> DoctorCheck {
    let client = match reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
    {
        Ok(c) => c,
        Err(err) => {
            return DoctorCheck {
                name: format!("network: {name}"),
                status: DoctorStatus::Fail,
                detail: err.to_string(),
            };
        }
    };
    match client.head(url).send() {
        Ok(resp) if resp.status().is_success() || resp.status().is_redirection() => DoctorCheck {
            name: format!("network: {name}"),
            status: DoctorStatus::Ok,
            detail: format!("{} reachable ({})", url, resp.status()),
        },
        Ok(resp) => DoctorCheck {
            name: format!("network: {name}"),
            status: DoctorStatus::Warn,
            detail: format!("HTTP {}", resp.status()),
        },
        Err(err) => DoctorCheck {
            name: format!("network: {name}"),
            status: DoctorStatus::Fail,
            detail: err.to_string(),
        },
    }
}

/// Whether project and cache can share files via hard links.
fn check_link_mode(store: &Store) -> DoctorCheck {
    use crate::store::LinkMode;
    let mode = LinkMode::from_env();
    if mode != LinkMode::Hardlink {
        return DoctorCheck {
            name: "link mode".to_string(),
            status: DoctorStatus::Ok,
            detail: match mode {
                LinkMode::Auto => "reflink where available, otherwise copy",
                _ => "copy (KIRA_BM_LINK_MODE=copy)",
            }
            .to_string(),
        };
    }
    let cache = store.cache_root().as_std_path();
    let project = store.project_root().as_std_path();
    let probe_src = cache.join(".kira-linkprobe");
    let probe_dst = project.join(".kira-linkprobe");
    let _ = std::fs::create_dir_all(cache);
    let _ = std::fs::create_dir_all(project);
    let _ = std::fs::remove_file(&probe_dst);
    let ok = std::fs::write(&probe_src, b"probe").is_ok()
        && std::fs::hard_link(&probe_src, &probe_dst).is_ok();
    let _ = std::fs::remove_file(&probe_src);
    let _ = std::fs::remove_file(&probe_dst);
    DoctorCheck {
        name: "link mode".to_string(),
        status: if ok {
            DoctorStatus::Ok
        } else {
            DoctorStatus::Warn
        },
        detail: if ok {
            "hardlink (cache and project share files without copying)".to_string()
        } else {
            "hardlink unavailable between cache and project (different filesystems); files will be copied"
                .to_string()
        },
    }
}

fn check_env_api_key() -> DoctorCheck {
    match std::env::var("NCBI_API_KEY") {
        Ok(v) if !v.trim().is_empty() => DoctorCheck {
            name: "NCBI_API_KEY".to_string(),
            status: DoctorStatus::Ok,
            detail: "set (10 req/s allowed)".to_string(),
        },
        _ => DoctorCheck {
            name: "NCBI_API_KEY".to_string(),
            status: DoctorStatus::Warn,
            detail: "not set (limited to 3 req/s on NCBI)".to_string(),
        },
    }
}
