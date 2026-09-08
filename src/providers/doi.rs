use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, LazyLock, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rayon::prelude::*;
use regex::Regex;
use reqwest::blocking::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::{DatasetSpecifier, Doi};
use crate::error::KiraError;
use crate::ncbi::ncbi_api_key;
use crate::utils::{build_query_url, encode_component, provider_status_error, send_with_retries};

const EUTILS_PROVIDER: &str = "NCBI E-utilities";
/// E-utilities accept a few hundred ids per POST comfortably.
const EUTILS_BATCH: usize = 200;
const PDB_CONTEXT_WINDOW: usize = 48;

const CROSSREF_BASE: &str = "https://api.crossref.org";
const EUTILS_BASE: &str = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils";
const RCSB_BASE: &str = "https://data.rcsb.org/rest/v1/core/entry";
const UNIPROT_BASE: &str = "https://rest.uniprot.org/uniprotkb";
const NCBI_DATASETS_BASE: &str = "https://api.ncbi.nlm.nih.gov/datasets/v2";
const ENA_PORTAL_BASE: &str = "https://www.ebi.ac.uk/ena/portal/api";
const GEO_TEXT_BASE: &str = "https://www.ncbi.nlm.nih.gov/geo/query/acc.cgi";

static RE_GSE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bGSE\d+\b").unwrap());
static RE_GSM: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bGSM\d+\b").unwrap());
static RE_SRR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bSRR\d+\b").unwrap());
static RE_ERR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bERR\d+\b").unwrap());
static RE_SRX: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bSRX\d+\b").unwrap());
static RE_SRR_OR_ERR: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(SRR\d+|ERR\d+)\b").unwrap());
static RE_BIOPROJECT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bPRJ[EN]A\d+\b").unwrap());
static RE_ENA_PROJECT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bERP\d+\b").unwrap());
static RE_GCA: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bGCA_\d+\.\d+\b").unwrap());
static RE_GCF: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bGCF_\d+\.\d+\b").unwrap());
static RE_PDB: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b(?:PDB[: ]?)?([1-9][A-Z0-9]{3})\b").unwrap());
/// Letter suffixes of 4-character tokens that are units/quantities, not PDB ids.
const PDB_FALSE_POSITIVE_SUFFIXES: &[&str] = &[
    "MM", "NM", "UM", "PM", "MG", "UG", "NG", "KG", "ML", "UL", "NL", "PL", "FL", "KB", "MB", "GB",
    "BP", "NT", "AA", "HR", "HRS", "MIN", "SEC", "KD", "KDA", "RPM", "TH", "ST", "ND", "RD", "MER",
    "CM", "PX", "MA", "MV", "KV", "GY", "MHZ", "KHZ", "MS", "US", "NS", "PS",
];
static RE_UNIPROT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\b(?:[OPQ][0-9][A-Z0-9]{3}[0-9]|[A-NR-Z][0-9](?:[A-Z][A-Z0-9]{2}[0-9]){1,2})\b")
        .unwrap()
});
static RE_RUN_FROM_XML: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"acc=\"(SRR\d+|ERR\d+)\""#).unwrap());

const VALIDATION_PARALLELISM: usize = 6;

#[derive(Debug, Clone)]
pub struct DoiResolver {
    client: Client,
    rate_limiter: Arc<RateLimiter>,
}

#[derive(Debug)]
struct RateLimiter {
    min_interval: Duration,
    last: Mutex<Option<Instant>>,
}

impl RateLimiter {
    fn new(min_interval: Duration) -> Self {
        Self {
            min_interval,
            last: Mutex::new(None),
        }
    }

    fn wait(&self) {
        let sleep_for = {
            let mut guard = match self.last.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            let now = Instant::now();
            let target = guard.map(|t| t + self.min_interval).unwrap_or(now);
            let sleep_for = target.checked_duration_since(now);
            *guard = Some(target.max(now));
            sleep_for
        };
        if let Some(d) = sleep_for {
            thread::sleep(d);
        }
    }
}

impl DoiResolver {
    pub fn new() -> Result<Self, KiraError> {
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(120))
            .user_agent(format!("kira-bm/{}", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| KiraError::CrossrefHttp(err.to_string()))?;
        // NCBI allows 3 req/s anonymously and 10 req/s with an API key
        // (the key is sent with every E-utilities call, see `eutils_post`).
        let interval = if ncbi_api_key().is_some() {
            Duration::from_millis(110)
        } else {
            Duration::from_millis(350)
        };
        Ok(Self {
            client,
            rate_limiter: Arc::new(RateLimiter::new(interval)),
        })
    }

    pub fn resolve(&self, doi: &Doi) -> Result<DoiResolution, KiraError> {
        self.resolve_with_progress(doi, |_| {})
    }

    pub fn resolve_with_progress<F>(
        &self,
        doi: &Doi,
        mut progress: F,
    ) -> Result<DoiResolution, KiraError>
    where
        F: FnMut(&str),
    {
        progress("doi.crossref.start");
        let crossref = self.fetch_crossref(doi)?;
        progress("doi.crossref.done");
        let (source, texts) = collect_source(&crossref);
        let extracted = extract_ids(&texts);
        progress(&format!(
            "doi.extract gse={} gsm={} srr={} err={} bioproject={} ena_project={} assembly={} pdb={} uniprot={}",
            extracted.geo_series.len(),
            extracted.geo_samples.len(),
            extracted.sra_runs.len(),
            extracted.ena_runs.len(),
            extracted.bioprojects.len(),
            extracted.ena_projects.len(),
            extracted.assemblies.len(),
            extracted.pdb.len(),
            extracted.uniprot.len()
        ));

        if extracted.is_empty() {
            return Err(KiraError::DoiResolution(
                "DOI resolved successfully, but no supported public dataset identifiers were found"
                    .to_string(),
            ));
        }

        let mut validation = ValidationSummary::default();
        let mut hydrated = HydratedSummary::default();
        let mut resolved_targets = BTreeSet::new();
        let mut unresolved = Vec::new();

        progress("doi.validate.pdb");
        let pdb_results = self.par_validate(&extracted.pdb, |id| self.validate_pdb(id))?;
        for (id, exists) in extracted.pdb.iter().zip(pdb_results) {
            validation.pdb.push(IdStatus::new("pdb", id, exists, None));
            if exists {
                resolved_targets.insert(ResolvedTarget::new("protein", id));
            } else {
                unresolved.push(UnresolvedId::new("pdb", id, "not found"));
            }
        }

        progress("doi.validate.uniprot");
        let uniprot_results =
            self.par_validate(&extracted.uniprot, |id| self.validate_uniprot(id))?;
        for (id, exists) in extracted.uniprot.iter().zip(uniprot_results) {
            validation
                .uniprot
                .push(IdStatus::new("uniprot", id, exists, None));
            if exists {
                resolved_targets.insert(ResolvedTarget::new("uniprot", id));
            } else {
                unresolved.push(UnresolvedId::new("uniprot", id, "not found"));
            }
        }

        progress("doi.validate.assembly");
        let assembly_results =
            self.par_validate(&extracted.assemblies, |id| self.validate_assembly(id))?;
        for (id, exists) in extracted.assemblies.iter().zip(assembly_results) {
            validation
                .assemblies
                .push(IdStatus::new("assembly", id, exists, None));
            if exists {
                resolved_targets.insert(ResolvedTarget::new("genome", id));
            } else {
                unresolved.push(UnresolvedId::new("assembly", id, "not found"));
            }
        }

        progress("doi.validate.srr");
        let srr_results = self.par_validate(&extracted.sra_runs, |id| self.validate_sra_run(id))?;
        for (id, exists) in extracted.sra_runs.iter().zip(srr_results) {
            validation
                .sra_runs
                .push(IdStatus::new("srr", id, exists, None));
            if exists {
                resolved_targets.insert(ResolvedTarget::new("srr", id));
            } else {
                unresolved.push(UnresolvedId::new("srr", id, "not found"));
            }
        }

        progress("doi.validate.err");
        let err_results = self.par_validate(&extracted.ena_runs, |id| self.validate_sra_run(id))?;
        for (id, exists) in extracted.ena_runs.iter().zip(err_results) {
            validation
                .ena_runs
                .push(IdStatus::new("err", id, exists, None));
            if exists {
                resolved_targets.insert(ResolvedTarget::new("srr", id));
            } else {
                unresolved.push(UnresolvedId::new("err", id, "not found"));
            }
        }

        progress("doi.hydrate.geo_series");
        for gse in &extracted.geo_series {
            let exists = self.validate_geo(gse)?;
            validation
                .geo_series
                .push(IdStatus::new("gse", gse, exists, None));
            if !exists {
                unresolved.push(UnresolvedId::new("gse", gse, "not found"));
                continue;
            }

            match self.hydrate_geo_series(gse) {
                Ok(geo) => {
                    for gsm in &geo.gsm {
                        validation
                            .geo_samples
                            .push(IdStatus::new("gsm", gsm, true, None));
                    }
                    let run_results =
                        self.par_validate(&geo.srr, |id| self.validate_sra_run(id))?;
                    for (run, exists) in geo.srr.iter().zip(run_results) {
                        validation.sra_runs.push(IdStatus::new(
                            "srr",
                            run,
                            exists,
                            Some("from gse".to_string()),
                        ));
                        if exists {
                            resolved_targets.insert(ResolvedTarget::new("srr", run));
                        } else {
                            unresolved.push(UnresolvedId::new("srr", run, "not found"));
                        }
                    }
                    hydrated.geo.push(geo);
                }
                Err(err) => {
                    unresolved.push(UnresolvedId::new(
                        "gse",
                        gse,
                        &format!("hydration failed: {}", err),
                    ));
                }
            }
        }

        progress("doi.hydrate.geo_samples");
        for gsm in &extracted.geo_samples {
            let exists = self.validate_geo(gsm)?;
            validation
                .geo_samples
                .push(IdStatus::new("gsm", gsm, exists, None));
            if !exists {
                unresolved.push(UnresolvedId::new("gsm", gsm, "not found"));
                continue;
            }
            match self.hydrate_geo_sample(gsm) {
                Ok(runs) => {
                    let run_results = self.par_validate(&runs, |id| self.validate_sra_run(id))?;
                    for (run, exists) in runs.iter().zip(run_results) {
                        validation.sra_runs.push(IdStatus::new(
                            "srr",
                            run,
                            exists,
                            Some("from gsm".to_string()),
                        ));
                        if exists {
                            resolved_targets.insert(ResolvedTarget::new("srr", run));
                        } else {
                            unresolved.push(UnresolvedId::new("srr", run, "not found"));
                        }
                    }
                }
                Err(err) => {
                    unresolved.push(UnresolvedId::new(
                        "gsm",
                        gsm,
                        &format!("hydration failed: {}", err),
                    ));
                }
            }
        }

        progress("doi.hydrate.bioproject");
        for project in &extracted.bioprojects {
            let ids = self.esearch_ids("bioproject", &format!("{project}[Accession]"))?;
            if ids.is_empty() {
                validation
                    .bioprojects
                    .push(IdStatus::new("bioproject", project, false, None));
                unresolved.push(UnresolvedId::new("bioproject", project, "not found"));
                continue;
            }
            validation
                .bioprojects
                .push(IdStatus::new("bioproject", project, true, None));
            match self.hydrate_bioproject(project, &ids) {
                Ok(item) => {
                    let run_results =
                        self.par_validate(&item.srr, |id| self.validate_sra_run(id))?;
                    for (run, exists) in item.srr.iter().zip(run_results) {
                        validation.sra_runs.push(IdStatus::new(
                            "srr",
                            run,
                            exists,
                            Some("from bioproject".to_string()),
                        ));
                        if exists {
                            resolved_targets.insert(ResolvedTarget::new("srr", run));
                        } else {
                            unresolved.push(UnresolvedId::new("srr", run, "not found"));
                        }
                    }
                    let asm_results =
                        self.par_validate(&item.assemblies, |id| self.validate_assembly(id))?;
                    for (acc, exists) in item.assemblies.iter().zip(asm_results) {
                        validation.assemblies.push(IdStatus::new(
                            "assembly",
                            acc,
                            exists,
                            Some("from bioproject".to_string()),
                        ));
                        if exists {
                            resolved_targets.insert(ResolvedTarget::new("genome", acc));
                        } else {
                            unresolved.push(UnresolvedId::new("assembly", acc, "not found"));
                        }
                    }
                    hydrated.bioprojects.push(item);
                }
                Err(err) => {
                    unresolved.push(UnresolvedId::new(
                        "bioproject",
                        project,
                        &format!("hydration failed: {}", err),
                    ));
                }
            }
        }

        progress("doi.hydrate.ena_project");
        for project in &extracted.ena_projects {
            match self.hydrate_ena_project(project) {
                Ok(item) => {
                    if item.runs.is_empty() {
                        validation.ena_projects.push(IdStatus::new(
                            "ena_project",
                            project,
                            false,
                            None,
                        ));
                        unresolved.push(UnresolvedId::new("ena_project", project, "no runs found"));
                        continue;
                    }
                    validation
                        .ena_projects
                        .push(IdStatus::new("ena_project", project, true, None));
                    let run_results =
                        self.par_validate(&item.runs, |id| self.validate_sra_run(id))?;
                    for (run, exists) in item.runs.iter().zip(run_results) {
                        validation.ena_runs.push(IdStatus::new(
                            "err",
                            run,
                            exists,
                            Some("from ena_project".to_string()),
                        ));
                        if exists {
                            resolved_targets.insert(ResolvedTarget::new("srr", run));
                        } else {
                            unresolved.push(UnresolvedId::new("err", run, "not found"));
                        }
                    }
                    hydrated.ena_projects.push(item);
                }
                Err(err) => {
                    unresolved.push(UnresolvedId::new(
                        "ena_project",
                        project,
                        &format!("hydration failed: {}", err),
                    ));
                }
            }
        }

        progress("doi.done");
        Ok(DoiResolution {
            doi: doi.as_str().to_string(),
            source,
            extracted,
            validation,
            hydrated,
            resolved_targets: resolved_targets.into_iter().collect(),
            unresolved,
        })
    }

    fn par_validate<F>(&self, ids: &[String], validator: F) -> Result<Vec<bool>, KiraError>
    where
        F: Fn(&str) -> Result<bool, KiraError> + Sync,
    {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(VALIDATION_PARALLELISM)
            .build()
            .map_err(|err| KiraError::CrossrefHttp(err.to_string()))?;
        pool.install(|| ids.par_iter().map(|id| validator(id)).collect())
    }

    fn fetch_crossref(&self, doi: &Doi) -> Result<CrossrefMessage, KiraError> {
        let url = format!("{}/works/{}", CROSSREF_BASE, encode_component(doi.as_str()));
        self.rate_limiter.wait();
        let response = self
            .client
            .get(&url)
            .send()
            .map_err(|err| KiraError::CrossrefHttp(err.to_string()))?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let message = response
                .text()
                .unwrap_or_else(|_| "Crossref request failed".to_string());
            return Err(KiraError::CrossrefStatus { status, message });
        }
        let payload: CrossrefResponse = response
            .json()
            .map_err(|err| KiraError::CrossrefHttp(err.to_string()))?;
        Ok(payload.message)
    }

    /// GET `url`; 2xx -> exists, 404 -> missing, anything else is an error
    /// (never silently reported as "not found").
    fn exists_at(&self, provider: &str, url: &str) -> Result<bool, KiraError> {
        let response = send_with_retries(
            || self.client.get(url),
            |m| KiraError::Provider {
                provider: provider.to_string(),
                message: m,
            },
        )?;
        let status = response.status();
        if status.is_success() {
            return Ok(true);
        }
        if status.as_u16() == 404 {
            return Ok(false);
        }
        Err(provider_status_error(provider, response))
    }

    fn validate_pdb(&self, id: &str) -> Result<bool, KiraError> {
        self.exists_at("RCSB", &format!("{}/{}", RCSB_BASE, id))
    }

    fn validate_uniprot(&self, id: &str) -> Result<bool, KiraError> {
        self.exists_at("UniProt", &format!("{}/{}.json", UNIPROT_BASE, id))
    }

    fn validate_assembly(&self, acc: &str) -> Result<bool, KiraError> {
        let url = format!(
            "{}/genome/accession/{}/dataset_report",
            NCBI_DATASETS_BASE, acc
        );
        let request_url = match ncbi_api_key() {
            Some(key) => build_query_url(&url, &[("api_key", key.as_str())]),
            None => url,
        };
        self.exists_at("NCBI Datasets", &request_url)
    }

    fn validate_sra_run(&self, acc: &str) -> Result<bool, KiraError> {
        let ids = self.esearch_ids("sra", &format!("{acc}[Accession]"))?;
        Ok(!ids.is_empty())
    }

    fn validate_geo(&self, acc: &str) -> Result<bool, KiraError> {
        let ids = self.esearch_ids("gds", &format!("{acc}[Accession]"))?;
        Ok(!ids.is_empty())
    }

    /// GSE -> runs. The batched `gds -> sra` elink covers most series in a
    /// handful of requests; the per-sample walk is only a fallback.
    fn hydrate_geo_series(&self, gse: &str) -> Result<HydratedGeo, KiraError> {
        let text = self.fetch_geo_text(gse)?;
        let gsm: Vec<String> = collect_unique(RE_GSM.find_iter(&text).map(|m| m.as_str()));
        let mut runs = BTreeSet::new();
        if let Ok(runs_from_links) = self.sra_runs_from_gds(gse) {
            runs.extend(runs_from_links);
        }
        if runs.is_empty() {
            for sample in &gsm {
                for run in self.hydrate_geo_sample(sample)? {
                    runs.insert(run);
                }
            }
        }

        Ok(HydratedGeo {
            gse: gse.to_string(),
            gsm,
            srr: runs.into_iter().collect(),
        })
    }

    fn hydrate_geo_sample(&self, gsm: &str) -> Result<Vec<String>, KiraError> {
        let text = self.fetch_geo_text(gsm)?;
        let mut runs: Vec<String> = collect_unique(
            RE_SRR_OR_ERR
                .captures_iter(&text)
                .filter_map(|c| c.get(1).map(|m| m.as_str())),
        );
        let srx: Vec<String> = collect_unique(RE_SRX.find_iter(&text).map(|m| m.as_str()));
        for accession in srx {
            for run in self.sra_runs_from_srx(&accession)? {
                runs.push(run);
            }
        }
        runs.sort();
        runs.dedup();
        Ok(runs)
    }

    fn sra_runs_from_gds(&self, gse: &str) -> Result<Vec<String>, KiraError> {
        let ids = self.esearch_ids("gds", &format!("{gse}[Accession]"))?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let sra_ids = self.elink_ids("gds", "sra", &ids)?;
        self.esummary_sra_runs(&sra_ids)
    }

    fn sra_runs_from_srx(&self, srx: &str) -> Result<Vec<String>, KiraError> {
        let ids = self.esearch_ids("sra", &format!("{srx}[Accession]"))?;
        self.esummary_sra_runs(&ids)
    }

    fn hydrate_bioproject(
        &self,
        acc: &str,
        ids: &[String],
    ) -> Result<HydratedBioProject, KiraError> {
        let sra_ids = self.elink_ids("bioproject", "sra", ids)?;
        let assembly_ids = self.elink_ids("bioproject", "assembly", ids)?;
        let srr = self.esummary_sra_runs(&sra_ids)?;
        let assemblies = self.esummary_assembly_accessions(&assembly_ids)?;
        Ok(HydratedBioProject {
            bioproject: acc.to_string(),
            srr,
            assemblies,
        })
    }

    fn hydrate_ena_project(&self, acc: &str) -> Result<HydratedEnaProject, KiraError> {
        let url = build_query_url(
            &format!("{ENA_PORTAL_BASE}/filereport"),
            &[
                ("accession", acc),
                ("result", "read_run"),
                ("fields", "run_accession"),
                ("format", "tsv"),
            ],
        );
        let response = send_with_retries(
            || self.client.get(&url),
            |m| KiraError::Provider {
                provider: "ENA".to_string(),
                message: m,
            },
        )?;
        if !response.status().is_success() {
            return Err(provider_status_error("ENA", response));
        }
        let text = response.text().map_err(|err| KiraError::Provider {
            provider: "ENA".to_string(),
            message: err.to_string(),
        })?;
        let mut runs = Vec::new();
        for line in text.lines().skip(1) {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            runs.push(trimmed.to_string());
        }
        runs.sort();
        runs.dedup();
        Ok(HydratedEnaProject {
            ena_project: acc.to_string(),
            runs,
        })
    }

    fn fetch_geo_text(&self, acc: &str) -> Result<String, KiraError> {
        let url = build_query_url(
            GEO_TEXT_BASE,
            &[
                ("acc", acc),
                ("targ", "self"),
                ("form", "text"),
                ("view", "quick"),
            ],
        );
        self.rate_limiter.wait();
        let response = send_with_retries(|| self.client.get(&url), KiraError::GeoHttp)?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let message = response
                .text()
                .unwrap_or_else(|_| "GEO request failed".to_string());
            return Err(KiraError::GeoStatus { status, message });
        }
        response
            .text()
            .map_err(|err| KiraError::GeoHttp(err.to_string()))
    }

    /// POSTs to an E-utilities endpoint with `tool`, `email` (`NCBI_EMAIL`)
    /// and `api_key` (`NCBI_API_KEY`) added, honouring the shared rate limit.
    /// Non-2xx responses are errors, never an empty result.
    fn eutils_post(&self, endpoint: &str, params: &[(&str, &str)]) -> Result<Value, KiraError> {
        let mut form: Vec<(String, String)> = params
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        form.push(("tool".to_string(), "kira-bm".to_string()));
        form.push(("retmode".to_string(), "json".to_string()));
        if let Ok(email) = std::env::var("NCBI_EMAIL")
            && !email.trim().is_empty()
        {
            form.push(("email".to_string(), email.trim().to_string()));
        }
        if let Some(key) = ncbi_api_key() {
            form.push(("api_key".to_string(), key));
        }
        let url = format!("{EUTILS_BASE}/{endpoint}");
        let body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(form.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .finish();
        self.rate_limiter.wait();
        let response = send_with_retries(
            || {
                self.client
                    .post(&url)
                    .header(
                        reqwest::header::CONTENT_TYPE,
                        "application/x-www-form-urlencoded",
                    )
                    .body(body.clone())
            },
            |m| KiraError::Provider {
                provider: EUTILS_PROVIDER.to_string(),
                message: m,
            },
        )?;
        if !response.status().is_success() {
            return Err(provider_status_error(EUTILS_PROVIDER, response));
        }
        response.json().map_err(|err| KiraError::Provider {
            provider: EUTILS_PROVIDER.to_string(),
            message: err.to_string(),
        })
    }

    fn esearch_ids(&self, db: &str, term: &str) -> Result<Vec<String>, KiraError> {
        let payload = self.eutils_post(
            "esearch.fcgi",
            &[("db", db), ("term", term), ("retmax", "10000")],
        )?;
        Ok(payload
            .pointer("/esearchresult/idlist")
            .and_then(|v| v.as_array())
            .map(|list| {
                list.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default())
    }

    fn elink_ids(&self, dbfrom: &str, db: &str, ids: &[String]) -> Result<Vec<String>, KiraError> {
        let mut output = Vec::new();
        for chunk in ids.chunks(EUTILS_BATCH) {
            let id_list = chunk.join(",");
            let payload = self.eutils_post(
                "elink.fcgi",
                &[("dbfrom", dbfrom), ("db", db), ("id", id_list.as_str())],
            )?;
            collect_elink_ids(&payload, &mut output);
        }
        output.sort();
        output.dedup();
        Ok(output)
    }

    fn esummary_sra_runs(&self, ids: &[String]) -> Result<Vec<String>, KiraError> {
        let mut runs = Vec::new();
        for chunk in ids.chunks(EUTILS_BATCH) {
            let id_list = chunk.join(",");
            let payload =
                self.eutils_post("esummary.fcgi", &[("db", "sra"), ("id", id_list.as_str())])?;
            collect_sra_runs(&payload, &mut runs);
        }
        runs.sort();
        runs.dedup();
        Ok(runs)
    }

    fn esummary_assembly_accessions(&self, ids: &[String]) -> Result<Vec<String>, KiraError> {
        let mut accs = Vec::new();
        for chunk in ids.chunks(EUTILS_BATCH) {
            let id_list = chunk.join(",");
            let payload = self.eutils_post(
                "esummary.fcgi",
                &[("db", "assembly"), ("id", id_list.as_str())],
            )?;
            collect_assembly_accessions(&payload, &mut accs);
        }
        accs.sort();
        accs.dedup();
        Ok(accs)
    }
}

fn collect_elink_ids(payload: &Value, output: &mut Vec<String>) {
    if let Some(linksets) = payload["linksets"].as_array() {
        for linkset in linksets {
            if let Some(dbs) = linkset["linksetdbs"].as_array() {
                for db in dbs {
                    if let Some(links) = db["links"].as_array() {
                        for link in links {
                            if let Some(value) = link.as_str() {
                                output.push(value.to_string());
                            } else if let Some(num) = link.as_u64() {
                                output.push(num.to_string());
                            }
                        }
                    }
                }
            }
        }
    }
}

fn collect_sra_runs(payload: &Value, runs: &mut Vec<String>) {
    if let Some(uids) = payload["result"]["uids"].as_array() {
        for uid in uids {
            if let Some(uid) = uid.as_str()
                && let Some(runs_xml) = payload["result"][uid]["runs"].as_str()
            {
                for cap in RE_RUN_FROM_XML.captures_iter(runs_xml) {
                    if let Some(m) = cap.get(1) {
                        runs.push(m.as_str().to_string());
                    }
                }
            }
        }
    }
}

fn collect_assembly_accessions(payload: &Value, accs: &mut Vec<String>) {
    if let Some(uids) = payload["result"]["uids"].as_array() {
        for uid in uids {
            if let Some(uid) = uid.as_str()
                && let Some(acc) = payload["result"][uid]["assemblyaccession"].as_str()
            {
                accs.push(acc.to_string());
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoiResolution {
    pub doi: String,
    pub source: DoiSourceMetadata,
    pub extracted: ExtractedIds,
    pub validation: ValidationSummary,
    pub hydrated: HydratedSummary,
    pub resolved_targets: Vec<ResolvedTarget>,
    pub unresolved: Vec<UnresolvedId>,
}

impl DoiResolution {
    pub fn resolved_specifiers(&self) -> Result<Vec<DatasetSpecifier>, KiraError> {
        let mut output = Vec::new();
        for target in &self.resolved_targets {
            if target.dataset_type == "doi" {
                continue;
            }
            let spec = format!("{}:{}", target.dataset_type, target.id);
            output.push(spec.parse()?);
        }
        Ok(output)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DoiSourceMetadata {
    pub title: Option<String>,
    pub abstract_text: Option<String>,
    pub references: Vec<String>,
    pub links: Vec<String>,
    pub data_availability: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExtractedIds {
    pub geo_series: Vec<String>,
    pub geo_samples: Vec<String>,
    pub sra_runs: Vec<String>,
    pub ena_runs: Vec<String>,
    pub bioprojects: Vec<String>,
    pub ena_projects: Vec<String>,
    pub assemblies: Vec<String>,
    pub pdb: Vec<String>,
    pub uniprot: Vec<String>,
}

impl ExtractedIds {
    pub fn is_empty(&self) -> bool {
        self.geo_series.is_empty()
            && self.geo_samples.is_empty()
            && self.sra_runs.is_empty()
            && self.ena_runs.is_empty()
            && self.bioprojects.is_empty()
            && self.ena_projects.is_empty()
            && self.assemblies.is_empty()
            && self.pdb.is_empty()
            && self.uniprot.is_empty()
    }

    pub fn counts(&self) -> BTreeMap<String, usize> {
        let mut map = BTreeMap::new();
        map.insert("gse".to_string(), self.geo_series.len());
        map.insert("gsm".to_string(), self.geo_samples.len());
        map.insert("srr".to_string(), self.sra_runs.len());
        map.insert("err".to_string(), self.ena_runs.len());
        map.insert("bioproject".to_string(), self.bioprojects.len());
        map.insert("ena_project".to_string(), self.ena_projects.len());
        map.insert("assembly".to_string(), self.assemblies.len());
        map.insert("pdb".to_string(), self.pdb.len());
        map.insert("uniprot".to_string(), self.uniprot.len());
        map
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ValidationSummary {
    pub geo_series: Vec<IdStatus>,
    pub geo_samples: Vec<IdStatus>,
    pub sra_runs: Vec<IdStatus>,
    pub ena_runs: Vec<IdStatus>,
    pub bioprojects: Vec<IdStatus>,
    pub ena_projects: Vec<IdStatus>,
    pub assemblies: Vec<IdStatus>,
    pub pdb: Vec<IdStatus>,
    pub uniprot: Vec<IdStatus>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HydratedSummary {
    pub geo: Vec<HydratedGeo>,
    pub bioprojects: Vec<HydratedBioProject>,
    pub ena_projects: Vec<HydratedEnaProject>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdStatus {
    pub id_type: String,
    pub id: String,
    pub exists: bool,
    pub source: Option<String>,
}

impl IdStatus {
    fn new(id_type: &str, id: &str, exists: bool, source: Option<String>) -> Self {
        Self {
            id_type: id_type.to_string(),
            id: id.to_string(),
            exists,
            source,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HydratedGeo {
    pub gse: String,
    pub gsm: Vec<String>,
    pub srr: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HydratedBioProject {
    pub bioproject: String,
    pub srr: Vec<String>,
    pub assemblies: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HydratedEnaProject {
    pub ena_project: String,
    pub runs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ResolvedTarget {
    pub dataset_type: String,
    pub id: String,
}

impl ResolvedTarget {
    fn new(dataset_type: &str, id: &str) -> Self {
        Self {
            dataset_type: dataset_type.to_string(),
            id: id.to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnresolvedId {
    pub id_type: String,
    pub id: String,
    pub reason: String,
}

impl UnresolvedId {
    fn new(id_type: &str, id: &str, reason: &str) -> Self {
        Self {
            id_type: id_type.to_string(),
            id: id.to_string(),
            reason: reason.to_string(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct CrossrefResponse {
    message: CrossrefMessage,
}

#[derive(Debug, Deserialize)]
struct CrossrefMessage {
    title: Option<Vec<String>>,
    #[serde(rename = "abstract")]
    abstract_text: Option<String>,
    reference: Option<Vec<CrossrefReference>>,
    link: Option<Vec<CrossrefLink>>,
    resource: Option<CrossrefResource>,
    assertion: Option<Vec<CrossrefAssertion>>,
}

#[derive(Debug, Deserialize)]
struct CrossrefReference {
    #[serde(rename = "DOI")]
    doi: Option<String>,
    unstructured: Option<String>,
    #[serde(rename = "article-title")]
    article_title: Option<String>,
    #[serde(rename = "series-title")]
    series_title: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CrossrefLink {
    #[serde(rename = "URL")]
    url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CrossrefResource {
    primary: Option<CrossrefResourcePrimary>,
}

#[derive(Debug, Deserialize)]
struct CrossrefResourcePrimary {
    #[serde(rename = "URL")]
    url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CrossrefAssertion {
    label: Option<String>,
    name: Option<String>,
    value: Option<String>,
}

fn collect_source(message: &CrossrefMessage) -> (DoiSourceMetadata, Vec<String>) {
    let title = message
        .title
        .as_ref()
        .and_then(|titles| titles.first().cloned());
    let abstract_text = message.abstract_text.clone();

    let mut references = Vec::new();
    if let Some(items) = &message.reference {
        for item in items {
            if let Some(doi) = &item.doi {
                references.push(doi.clone());
            }
            if let Some(text) = &item.unstructured {
                references.push(text.clone());
            }
            if let Some(text) = &item.article_title {
                references.push(text.clone());
            }
            if let Some(text) = &item.series_title {
                references.push(text.clone());
            }
        }
    }

    let mut links = Vec::new();
    if let Some(items) = &message.link {
        for item in items {
            if let Some(url) = &item.url {
                links.push(url.clone());
            }
        }
    }
    if let Some(resource) = &message.resource
        && let Some(primary) = &resource.primary
        && let Some(url) = &primary.url
    {
        links.push(url.clone());
    }

    let mut data_availability = Vec::new();
    if let Some(assertions) = &message.assertion {
        for assertion in assertions {
            let label = assertion
                .label
                .as_ref()
                .or(assertion.name.as_ref())
                .map(|value| value.to_lowercase());
            if let Some(label) = label
                && (label.contains("data availability") || label.contains("data"))
                && let Some(value) = &assertion.value
            {
                data_availability.push(value.clone());
            }
        }
    }

    let mut texts = Vec::new();
    if let Some(value) = &title {
        texts.push(value.clone());
    }
    if let Some(value) = &abstract_text {
        texts.push(value.clone());
    }
    texts.extend(references.clone());
    texts.extend(links.clone());
    texts.extend(data_availability.clone());

    (
        DoiSourceMetadata {
            title,
            abstract_text,
            references,
            links,
            data_availability,
        },
        texts,
    )
}

pub fn extract_ids(texts: &[String]) -> ExtractedIds {
    let mut geo_series = BTreeSet::new();
    let mut geo_samples = BTreeSet::new();
    let mut sra_runs = BTreeSet::new();
    let mut ena_runs = BTreeSet::new();
    let mut bioprojects = BTreeSet::new();
    let mut ena_projects = BTreeSet::new();
    let mut assemblies = BTreeSet::new();
    let mut pdb = BTreeSet::new();
    let mut uniprot = BTreeSet::new();

    for text in texts {
        for value in RE_GSE.find_iter(text) {
            geo_series.insert(value.as_str().to_string());
        }
        for value in RE_GSM.find_iter(text) {
            geo_samples.insert(value.as_str().to_string());
        }
        for value in RE_SRR.find_iter(text) {
            sra_runs.insert(value.as_str().to_string());
        }
        for value in RE_ERR.find_iter(text) {
            ena_runs.insert(value.as_str().to_string());
        }
        for value in RE_BIOPROJECT.find_iter(text) {
            bioprojects.insert(value.as_str().to_string());
        }
        for value in RE_ENA_PROJECT.find_iter(text) {
            ena_projects.insert(value.as_str().to_string());
        }
        for value in RE_GCA.find_iter(text) {
            assemblies.insert(value.as_str().to_string());
        }
        for value in RE_GCF.find_iter(text) {
            assemblies.insert(value.as_str().to_string());
        }
        for caps in RE_PDB.captures_iter(text) {
            if let Some(m) = caps.get(1) {
                let candidate = m.as_str().to_ascii_uppercase();
                if looks_like_pdb(&candidate, m.as_str(), text, caps.get(0).unwrap().start()) {
                    pdb.insert(candidate);
                }
            }
        }
        for value in RE_UNIPROT.find_iter(text) {
            uniprot.insert(value.as_str().to_string());
        }
    }

    ExtractedIds {
        geo_series: geo_series.into_iter().collect(),
        geo_samples: geo_samples.into_iter().collect(),
        sra_runs: sra_runs.into_iter().collect(),
        ena_runs: ena_runs.into_iter().collect(),
        bioprojects: bioprojects.into_iter().collect(),
        ena_projects: ena_projects.into_iter().collect(),
        assemblies: assemblies.into_iter().collect(),
        pdb: pdb.into_iter().collect(),
        uniprot: uniprot.into_iter().collect(),
    }
}

/// Heuristic filter for 4-character PDB candidates found in free text.
///
/// Accepts a token when it is explicitly labelled (`PDB 1LYZ`, `PDB: 1lyz`)
/// or when "pdb"/"rcsb" appears shortly before it. Otherwise the token must be
/// written entirely in upper case (ids in papers are `1LYZ`, while quantities
/// such as `10mM`, `24hr`, `50ml` are mixed case) and must not end with a
/// unit-like suffix.
pub fn looks_like_pdb(candidate: &str, raw_match: &str, context: &str, match_start: usize) -> bool {
    if candidate.len() != 4 {
        return false;
    }
    if !candidate.chars().any(|c| c.is_ascii_alphabetic()) {
        return false;
    }
    if looks_like_year(candidate) {
        return false;
    }
    let raw_lower = raw_match.to_ascii_lowercase();
    if raw_lower.starts_with("pdb") {
        return true;
    }
    let window_start = context[..match_start]
        .char_indices()
        .rev()
        .nth(PDB_CONTEXT_WINDOW)
        .map(|(i, _)| i)
        .unwrap_or(0);
    let before = context[window_start..match_start].to_ascii_lowercase();
    if before.contains("pdb") || before.contains("rcsb") {
        return true;
    }
    let token: String = raw_match
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    let all_upper = token
        .chars()
        .all(|c| c.is_ascii_digit() || c.is_ascii_uppercase());
    if !all_upper {
        return false;
    }
    let letters: String = candidate
        .chars()
        .skip_while(|c| c.is_ascii_digit())
        .collect();
    !PDB_FALSE_POSITIVE_SUFFIXES.contains(&letters.as_str())
}

fn looks_like_year(candidate: &str) -> bool {
    if candidate.len() != 4 || !candidate.chars().all(|c| c.is_ascii_digit()) {
        return false;
    }
    let year: u32 = candidate.parse().unwrap_or(0);
    (1500..=2100).contains(&year)
}

fn collect_unique<'a, I>(iter: I) -> Vec<String>
where
    I: Iterator<Item = &'a str>,
{
    let mut out: Vec<String> = iter.map(str::to_string).collect();
    out.sort();
    out.dedup();
    out
}
