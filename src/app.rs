use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use camino::{Utf8Path, Utf8PathBuf};
use flate2::Compression;
use flate2::write::GzEncoder;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config::{
    Config, DatasetRequest, DoiEntry, GenomeEntry, GenomeEntryObject, IdEntry, ProteinEntry,
    ProteinEntryObject, ResolvedConfig, SrrEntry, SrrEntryObject, UniprotEntry, normalize_include,
};
use crate::domain::{
    DatasetSpecifier, Doi, GenomeAccession, GeoSeriesAccession, ProteinFormat, ProteinId,
    SrrFormat, SrrId, UniprotId,
};
use crate::error::KiraError;
use crate::geo::{GeoClient, SoftSummary, parse_soft_file};
use crate::knowledge::{
    GO_CURRENT_URL, KEGG_LICENSE_NOTE, KEGG_PATHWAY_KO_URL, KEGG_PATHWAY_LIST_URL, KnowledgeClient,
    REACTOME_PATHWAYS_URL, REACTOME_UNIPROT_URL, go_release_url, parse_go_header,
};
use crate::lock::{LockEntry, LockKind, Lockfile, now_iso};
use crate::ncbi::NcbiClient;
use crate::providers::alphafold::AlphafoldClient;
use crate::providers::doi::{DoiResolution, DoiResolver};
use crate::providers::ena::EnaClient;
use crate::providers::ensembl::EnsemblClient;
use crate::providers::pfam::PfamClient;
use crate::rcsb::{RcsbClient, RcsbMetadata};
use crate::srr::{FastqLayout, SrrClient, ToolInfo, checked_fastq_layout};
use crate::store::{Metadata, Store, atomic_rename_dir};
use crate::uniprot::UniprotClient;
use crate::utils::download_jobs;

const IO_BUF: usize = 256 * 1024;
const FASTQ_GZIP_LEVEL: u32 = 4;

#[derive(Debug, Clone, Default)]
pub struct FetchOptions {
    pub force: bool,
    pub no_cache: bool,
    pub dry_run: bool,
    pub locked: bool,
    pub offline: bool,
    /// `expression:` also downloads per-sample supplementary files
    /// (series-level files only by default).
    pub geo_samples: bool,
}

#[derive(Debug, Clone, Default)]
pub struct FetchOverrides {
    pub protein_format: Option<ProteinFormat>,
    pub srr_format: Option<SrrFormat>,
    pub srr_paired: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FetchResult {
    pub items: Vec<FetchItemResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<FetchSummary>,
    /// Number of items whose `action` is `error`.
    pub failed: usize,
}

impl FetchResult {
    pub fn errors(&self) -> impl Iterator<Item = &FetchItemResult> {
        self.items.iter().filter(|i| i.error.is_some())
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct FetchItemResult {
    pub dataset_type: String,
    pub id: String,
    pub format: Option<String>,
    pub source: String,
    /// `project` | `cache` | `download` | `dry-run` | `error`
    pub action: String,
    pub project_path: Option<String>,
    pub cache_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub options: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FetchSummary {
    pub kind: String,
    pub doi: Option<String>,
    pub id_counts: Vec<IdCount>,
    pub resolved_targets: usize,
    pub unresolved: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct IdCount {
    pub id_type: String,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct ListResult {
    pub datasets: Vec<ListEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ListEntry {
    pub dataset_type: String,
    pub id: String,
    pub format: Option<String>,
    pub source: Option<String>,
    pub project_path: Option<String>,
    pub cache_path: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct InfoResult {
    pub dataset_type: String,
    pub id: String,
    pub format: Option<String>,
    pub source: Option<String>,
    pub project_path: Option<String>,
    pub cache_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub options: Option<Value>,
    pub details: Option<Value>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ClearResult {
    pub cleared: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct InitResult {
    pub path: String,
    pub written: bool,
    pub counts: InitCounts,
}

#[derive(Debug, Clone, Serialize)]
pub struct InitCounts {
    pub proteins: usize,
    pub genomes: usize,
    pub srr: usize,
    pub uniprot: usize,
    pub doi: usize,
    pub expression: usize,
    pub expression10x: usize,
    pub alphafold: usize,
    pub ensembl: usize,
    pub pfam: usize,
    pub knowledge: usize,
}

#[derive(Debug, Clone, Copy)]
pub enum ProgressSinkKind {
    Fetch,
    List,
    Info,
    Clear,
}

#[derive(Debug, Clone)]
pub struct ProgressEvent {
    pub message: String,
    pub elapsed: Option<Duration>,
}

pub trait ProgressSink {
    fn event(&self, event: ProgressEvent);
}

fn emit(sink: &dyn ProgressSink, message: impl Into<String>) {
    sink.event(ProgressEvent {
        message: message.into(),
        elapsed: None,
    });
}

#[derive(Clone)]
pub struct App<
    N: NcbiClient,
    R: RcsbClient,
    S: SrrClient,
    U: UniprotClient,
    G: GeoClient,
    K: KnowledgeClient,
    A: AlphafoldClient = crate::providers::alphafold::AlphafoldHttpClient,
    E: EnsemblClient = crate::providers::ensembl::EnsemblHttpClient,
    P: PfamClient = crate::providers::pfam::PfamHttpClient,
    EN: EnaClient = crate::providers::ena::EnaHttpClient,
> {
    store: Store,
    ncbi: N,
    rcsb: R,
    srr: S,
    uniprot: U,
    geo: G,
    knowledge: K,
    alphafold: Option<A>,
    ensembl: Option<E>,
    pfam: Option<P>,
    ena: Option<EN>,
}

// ---------------------------------------------------------------------------
// Shared placement machinery
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetKind {
    /// A single file; sibling files written next to it in staging (e.g.
    /// `metadata.json`) are placed into the same directory.
    File,
    Dir,
}

struct Placement {
    dataset_type: &'static str,
    id: String,
    format: Option<String>,
    source: &'static str,
    kind: TargetKind,
    project_target: Utf8PathBuf,
    cache_target: Utf8PathBuf,
    /// Request options that are part of the dataset identity (e.g. genome
    /// `include`). A cached copy is only reused when they match.
    request_options: Option<Value>,
    /// For directory datasets shared by several formats (srr): an existing
    /// copy only counts when it contains a file with this suffix.
    required_suffix: Option<String>,
}

fn has_file_with_suffix(dir: &Utf8Path, suffix: Option<&str>) -> bool {
    let Some(suffix) = suffix else {
        return true;
    };
    fs::read_dir(dir.as_std_path())
        .map(|entries| {
            entries
                .flatten()
                .any(|e| e.file_name().to_string_lossy().ends_with(suffix))
        })
        .unwrap_or(false)
}

#[derive(Debug, Default)]
struct Produced {
    /// Extra facts recorded in metadata (merged over request options).
    options: Option<Value>,
    release: Option<String>,
}

/// Every key of `requested` must be present with the same value in `stored`.
fn options_match(stored: Option<&Value>, requested: Option<&Value>) -> bool {
    match (stored, requested) {
        (_, None) => true,
        (None, Some(_)) => false,
        (Some(s), Some(r)) => match (s.as_object(), r.as_object()) {
            (Some(so), Some(ro)) => ro.iter().all(|(k, v)| so.get(k) == Some(v)),
            _ => s == r,
        },
    }
}

fn merge_options(base: Option<Value>, extra: Option<Value>) -> Option<Value> {
    match (base, extra) {
        (None, None) => None,
        (Some(b), None) => Some(b),
        (None, Some(e)) => Some(e),
        (Some(mut b), Some(e)) => {
            if let (Some(bo), Some(eo)) = (b.as_object_mut(), e.as_object()) {
                for (k, v) in eo {
                    bo.insert(k.clone(), v.clone());
                }
                Some(b)
            } else {
                Some(e)
            }
        }
    }
}

fn item_result(p: &Placement, action: &str, project: bool, cache: bool) -> FetchItemResult {
    FetchItemResult {
        dataset_type: p.dataset_type.to_string(),
        id: p.id.clone(),
        format: p.format.clone(),
        source: p.source.to_string(),
        action: action.to_string(),
        project_path: project.then(|| p.project_target.to_string()),
        cache_path: cache.then(|| p.cache_target.to_string()),
        release: None,
        options: None,
        error: None,
    }
}

fn error_item(
    dataset_type: &str,
    id: &str,
    format: Option<String>,
    err: &KiraError,
) -> FetchItemResult {
    FetchItemResult {
        dataset_type: dataset_type.to_string(),
        id: id.to_string(),
        format,
        source: String::new(),
        action: "error".to_string(),
        project_path: None,
        cache_path: None,
        release: None,
        options: None,
        error: Some(err.to_string()),
    }
}

fn fs_err(err: impl std::fmt::Display) -> KiraError {
    KiraError::Filesystem(err.to_string())
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), KiraError> {
    let bytes = serde_json::to_vec_pretty(value).map_err(fs_err)?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(fs_err)?;
    }
    fs::write(path, bytes).map_err(fs_err)
}

impl<
    N: NcbiClient,
    R: RcsbClient,
    S: SrrClient,
    U: UniprotClient,
    G: GeoClient,
    K: KnowledgeClient,
    A: AlphafoldClient,
    E: EnsemblClient,
    P: PfamClient,
    EN: EnaClient,
> App<N, R, S, U, G, K, A, E, P, EN>
{
    pub fn new(store: Store, ncbi: N, rcsb: R, srr: S, uniprot: U, geo: G, knowledge: K) -> Self {
        Self {
            store,
            ncbi,
            rcsb,
            srr,
            uniprot,
            geo,
            knowledge,
            alphafold: None,
            ensembl: None,
            pfam: None,
            ena: None,
        }
    }

    pub fn with_alphafold(mut self, client: A) -> Self {
        self.alphafold = Some(client);
        self
    }

    pub fn with_ensembl(mut self, client: E) -> Self {
        self.ensembl = Some(client);
        self
    }

    pub fn with_pfam(mut self, client: P) -> Self {
        self.pfam = Some(client);
        self
    }

    pub fn with_ena(mut self, client: EN) -> Self {
        self.ena = Some(client);
        self
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    // ----- public commands ---------------------------------------------------

    pub fn fetch(
        &self,
        specifier: Option<DatasetSpecifier>,
        config: Option<&ResolvedConfig>,
        overrides: FetchOverrides,
        options: FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchResult, KiraError> {
        let _project_guard = if options.dry_run {
            None
        } else {
            let guard = self.store.lock_project()?;
            self.store.ensure_project_root()?;
            if !options.locked {
                crate::publication::recover(
                    &self.store,
                    &Lockfile::project_path(self.store.project_root()),
                )?;
            }
            self.store.cleanup_stale_temp();
            Some(guard)
        };
        if options.locked {
            Lockfile::load_required(&Lockfile::project_path(self.store.project_root()))?;
        }
        let mut result = self.fetch_inner(specifier, config, overrides, options.clone(), sink)?;
        result.failed = result.items.iter().filter(|i| i.error.is_some()).count();
        if !options.dry_run && !options.locked {
            self.update_lockfile(&result.items, sink)?;
        }
        Ok(result)
    }

    fn fetch_inner(
        &self,
        specifier: Option<DatasetSpecifier>,
        config: Option<&ResolvedConfig>,
        overrides: FetchOverrides,
        options: FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchResult, KiraError> {
        if let Some(DatasetSpecifier::Doi(doi)) = &specifier {
            return self.fetch_doi(doi.clone(), overrides, options, sink);
        }
        if let Some(spec) = specifier {
            let item = self.fetch_single(spec.into(), &overrides, &options, sink);
            let failed = usize::from(item.error.is_some());
            return Ok(FetchResult {
                items: vec![item],
                summary: None,
                failed,
            });
        }
        if options.locked && config.is_none() {
            return self.restore_from_lock(&options, sink);
        }
        let Some(config) = config else {
            return Err(KiraError::MissingConfig);
        };

        let mut items = Vec::new();
        for request in config.requests() {
            if let DatasetSpecifier::Doi(doi) = &request.specifier {
                match self.fetch_doi(doi.clone(), overrides.clone(), options.clone(), sink) {
                    Ok(result) => items.extend(result.items),
                    Err(err) => {
                        emit(sink, format!("error doi {}: {err}", doi.as_str()));
                        items.push(error_item("doi", doi.as_str(), None, &err));
                    }
                }
            } else {
                items.push(self.fetch_single(request, &overrides, &options, sink));
            }
        }

        let failed = items.iter().filter(|i| i.error.is_some()).count();
        Ok(FetchResult {
            items,
            summary: None,
            failed,
        })
    }

    fn restore_from_lock(
        &self,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchResult, KiraError> {
        let lock = Lockfile::load_required(&Lockfile::project_path(self.store.project_root()))?;
        let mut items = Vec::with_capacity(lock.entries.len());
        for entry in lock.entries.values() {
            let result = (|| {
                let mut request = request_from_lock_entry(entry)?;
                if let DatasetSpecifier::Doi(doi) = &request.specifier {
                    return self.materialize_doi(doi, options, sink);
                }
                let mut options = options.clone();
                let recorded = entry.options.as_ref();
                options.geo_samples = recorded
                    .and_then(|data| data.get("samples"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                request.srr_paired = recorded
                    .and_then(|data| data.get("paired"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                Ok(self.fetch_single(request, &FetchOverrides::default(), &options, sink))
            })();
            items.push(result.unwrap_or_else(|err| {
                error_item(&entry.dataset_type, &entry.id, entry.format.clone(), &err)
            }));
        }
        let failed = items.iter().filter(|item| item.error.is_some()).count();
        Ok(FetchResult {
            items,
            summary: None,
            failed,
        })
    }

    fn fetch_single(
        &self,
        mut request: DatasetRequest,
        overrides: &FetchOverrides,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> FetchItemResult {
        request.protein_format = overrides.protein_format.unwrap_or(request.protein_format);
        request.srr_format = overrides.srr_format.unwrap_or(request.srr_format);
        request.srr_paired = overrides.srr_paired.unwrap_or(request.srr_paired);
        let format = request.format();
        let DatasetRequest {
            specifier,
            protein_format,
            srr_format,
            srr_paired,
            genome_include,
        } = request;
        let dataset_type = specifier.dataset_type();
        let id = specifier.id();
        let result = match specifier {
            DatasetSpecifier::Protein(id) => self.fetch_protein(id, protein_format, options, sink),
            DatasetSpecifier::Genome(acc) => self.fetch_genome(
                acc,
                genome_include.unwrap_or_else(crate::config::default_genome_include),
                options,
                sink,
            ),
            DatasetSpecifier::Srr(id) => self.fetch_srr(id, srr_format, srr_paired, options, sink),
            DatasetSpecifier::Uniprot(id) => self.fetch_uniprot(id, options, sink),
            DatasetSpecifier::Doi(_) => Err(KiraError::DoiResolution(
                "doi resolution must be invoked from the top-level fetch".to_string(),
            )),
            DatasetSpecifier::Expression(acc) => self.fetch_expression(acc, false, options, sink),
            DatasetSpecifier::Expression10x(acc) => self.fetch_expression(acc, true, options, sink),
            DatasetSpecifier::Alphafold(id) => self.fetch_alphafold(id, options, sink),
            DatasetSpecifier::Ensembl(spec) => self.fetch_ensembl(spec, options, sink),
            DatasetSpecifier::Pfam(id) => self.fetch_pfam(id, options, sink),
            spec @ (DatasetSpecifier::Go(_)
            | DatasetSpecifier::Kegg
            | DatasetSpecifier::Reactome) => self.fetch_knowledge(spec, options, sink),
        };
        match result {
            Ok(item) => item,
            Err(err) => {
                emit(sink, format!("error {dataset_type}:{id}: {err}"));
                error_item(dataset_type, &id, format, &err)
            }
        }
    }

    fn update_lockfile(
        &self,
        items: &[FetchItemResult],
        sink: &dyn ProgressSink,
    ) -> Result<(), KiraError> {
        if items.is_empty() {
            return Ok(());
        }
        let lock_path = Lockfile::project_path(self.store.project_root());
        let project_dir = Lockfile::project_dir(self.store.project_root());
        let mut lock = Lockfile::load(&lock_path)?;
        let mut changed = false;
        for item in items {
            if item.error.is_some() || item.action != "project" {
                continue;
            }
            let Some(path) = item.project_path.as_deref() else {
                continue;
            };
            let std_path = Path::new(path);
            if !std_path.exists() {
                continue;
            }
            let rel = Store::relativize(
                Utf8Path::from_path(&project_dir).unwrap_or(self.store.project_dir()),
                Utf8Path::new(path),
            );
            // Earlier versions could leave multiple SRR entries pointing to the same path.
            if item.dataset_type == "srr" {
                let previous_count = lock.entries.len();
                lock.entries.retain(|_, previous| {
                    previous.dataset_type != item.dataset_type
                        || previous.id != item.id
                        || previous.resolved_path != rel
                        || previous.format == item.format
                });
                changed |= previous_count != lock.entries.len();
            }
            // Unchanged datasets keep their entry: re-hashing gigabytes on
            // every run is what made `kira-bm fetch` slow.
            if let Some(existing) = lock.get(&item.dataset_type, &item.id, item.format.as_deref())
                && existing.resolved_path == rel
            {
                continue;
            }
            let (kind, digest, size) = if std_path.is_dir() {
                (
                    LockKind::Directory,
                    crate::hashing::sha256_dir(std_path)?,
                    None,
                )
            } else {
                (
                    LockKind::File,
                    crate::hashing::sha256_file(std_path)?,
                    fs::metadata(std_path).ok().map(|m| m.len()),
                )
            };
            lock.upsert(LockEntry {
                dataset_type: item.dataset_type.clone(),
                id: item.id.clone(),
                source: item.source.clone(),
                format: item.format.clone(),
                release: item.release.clone(),
                kind,
                algorithm: "sha256".to_string(),
                digest,
                resolved_path: rel,
                size_bytes: size,
                recorded_at: now_iso(),
                source_urls: item
                    .options
                    .as_ref()
                    .and_then(|opts| opts.get("source_urls"))
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect(),
                options: item.options.clone(),
            });
            changed = true;
        }
        if changed {
            lock.save(&lock_path)?;
            emit(sink, format!("lockfile updated: {}", lock_path.display()));
        }
        Ok(())
    }

    pub fn verify(&self) -> Result<crate::verify::VerifyReport, KiraError> {
        crate::verify::verify_project(&self.store)
    }

    pub fn doctor(&self) -> Result<crate::doctor::DoctorReport, KiraError> {
        crate::doctor::run_doctor(&self.store)
    }

    pub fn list(&self, sink: &dyn ProgressSink) -> Result<ListResult, KiraError> {
        emit(sink, "phase=Resolve; scanning stores");
        let project_metadata = Store::list_metadata(self.store.project_root())?;
        let cache_metadata = Store::list_metadata(self.store.cache_root())?;

        let mut map = BTreeMap::<(String, String, Option<String>), ListEntry>::new();
        for entry in project_metadata {
            let key = (
                entry.dataset_type.clone(),
                entry.id.clone(),
                entry.format.clone(),
            );
            let value = map.entry(key).or_insert_with(|| ListEntry {
                dataset_type: entry.dataset_type.clone(),
                id: entry.id.clone(),
                format: entry.format.clone(),
                source: Some(entry.source.clone()),
                project_path: None,
                cache_path: None,
            });
            value.project_path = Some(entry.resolved_path);
        }
        for entry in cache_metadata {
            let key = (
                entry.dataset_type.clone(),
                entry.id.clone(),
                entry.format.clone(),
            );
            let value = map.entry(key).or_insert_with(|| ListEntry {
                dataset_type: entry.dataset_type.clone(),
                id: entry.id.clone(),
                format: entry.format.clone(),
                source: Some(entry.source.clone()),
                project_path: None,
                cache_path: None,
            });
            value.cache_path = Some(entry.resolved_path);
        }
        Ok(ListResult {
            datasets: map.into_values().collect(),
        })
    }

    pub fn info(
        &self,
        specifier: DatasetSpecifier,
        sink: &dyn ProgressSink,
    ) -> Result<InfoResult, KiraError> {
        self.info_with_format(specifier, None, sink)
    }

    pub fn info_with_format(
        &self,
        specifier: DatasetSpecifier,
        format: Option<&str>,
        sink: &dyn ProgressSink,
    ) -> Result<InfoResult, KiraError> {
        let dataset_type = specifier.dataset_type().to_string();
        let id = specifier.id();
        emit(sink, format!("phase=Resolve; looking up {id}"));

        let project_meta =
            Store::find_metadata(self.store.project_root(), &dataset_type, &id, format);
        let cache_meta = Store::find_metadata(self.store.cache_root(), &dataset_type, &id, format);
        if project_meta.is_none() && cache_meta.is_none() {
            return Err(KiraError::DatasetNotFound(format!("{dataset_type}:{id}")));
        }
        let details = load_details(&dataset_type, project_meta.as_ref(), cache_meta.as_ref());
        let pick = |f: &dyn Fn(&Metadata) -> Option<String>| {
            project_meta
                .as_ref()
                .and_then(f)
                .or_else(|| cache_meta.as_ref().and_then(f))
        };
        Ok(InfoResult {
            format: pick(&|m| m.format.clone()),
            source: pick(&|m| Some(m.source.clone())),
            options: project_meta
                .as_ref()
                .and_then(|m| m.options.clone())
                .or_else(|| cache_meta.as_ref().and_then(|m| m.options.clone())),
            project_path: project_meta.map(|m| m.resolved_path),
            cache_path: cache_meta.map(|m| m.resolved_path),
            dataset_type,
            id,
            details,
        })
    }

    pub fn clear(&self, sink: &dyn ProgressSink) -> Result<ClearResult, KiraError> {
        emit(sink, "phase=Store; clearing project store");
        self.store.clear_project()?;
        Ok(ClearResult { cleared: true })
    }

    pub fn init_config(&self, sink: &dyn ProgressSink) -> Result<InitResult, KiraError> {
        emit(sink, "phase=Resolve; scanning project store");
        let metadata = Store::list_metadata(self.store.project_root())?;
        let mut config = Config {
            schema_version: Some(1),
            ..Config::default()
        };
        let mut seen = std::collections::HashSet::new();

        for entry in metadata {
            let id = entry.id.clone();
            match entry.dataset_type.as_str() {
                "protein" => {
                    let format = entry.format.as_deref().and_then(parse_protein_format);
                    match format {
                        Some(ProteinFormat::Cif) | None => {
                            config.proteins.push(ProteinEntry::Shorthand(id))
                        }
                        Some(format) => {
                            config
                                .proteins
                                .push(ProteinEntry::Detailed(ProteinEntryObject {
                                    id,
                                    format: Some(format),
                                }))
                        }
                    }
                }
                "genome" => {
                    let include = entry
                        .options
                        .as_ref()
                        .and_then(|o| o.get("include"))
                        .and_then(|v| serde_json::from_value::<Vec<String>>(v.clone()).ok());
                    match include {
                        Some(inc)
                            if inc
                                != normalize_include(crate::config::default_genome_include()) =>
                        {
                            config
                                .genomes
                                .push(GenomeEntry::Detailed(GenomeEntryObject {
                                    accession: id,
                                    include: Some(inc),
                                }))
                        }
                        _ => config.genomes.push(GenomeEntry::Shorthand(id)),
                    }
                }
                "srr" => {
                    if !seen.insert(("srr", id.clone())) {
                        continue;
                    }
                    let format = entry.format.as_deref().and_then(|f| match f {
                        "fastq" => Some(SrrFormat::Fastq),
                        "fasta" => Some(SrrFormat::Fasta),
                        _ => None,
                    });
                    let paired = entry
                        .options
                        .as_ref()
                        .and_then(|o| o.get("paired"))
                        .and_then(|v| v.as_bool());
                    if matches!(format, Some(SrrFormat::Fastq) | None) && !paired.unwrap_or(false) {
                        config.srr.push(SrrEntry::Shorthand(id));
                    } else {
                        config
                            .srr
                            .push(SrrEntry::Detailed(SrrEntryObject { id, format, paired }));
                    }
                }
                "uniprot" => config.uniprot.push(UniprotEntry::Shorthand(id)),
                "doi" => config.doi.push(DoiEntry::Shorthand(id)),
                "expression" => config.expression.push(IdEntry::Shorthand(id)),
                "expression10x" => config.expression10x.push(IdEntry::Shorthand(id)),
                "alphafold" => config.alphafold.push(IdEntry::Shorthand(id)),
                "ensembl" => config.ensembl.push(IdEntry::Shorthand(id)),
                "pfam" => config.pfam.push(IdEntry::Shorthand(id)),
                "go" | "kegg" | "reactome" => config.knowledge.push(id),
                _ => {}
            }
        }

        emit(sink, "phase=Store; writing kira-bm.json");
        let path = self.store.project_dir().join("kira-bm.json");
        write_config_atomic(path.as_std_path(), &config)?;

        Ok(InitResult {
            path: path.to_string(),
            written: true,
            counts: InitCounts {
                proteins: config.proteins.len(),
                genomes: config.genomes.len(),
                srr: config.srr.len(),
                uniprot: config.uniprot.len(),
                doi: config.doi.len(),
                expression: config.expression.len(),
                expression10x: config.expression10x.len(),
                alphafold: config.alphafold.len(),
                ensembl: config.ensembl.len(),
                pfam: config.pfam.len(),
                knowledge: config.knowledge.len(),
            },
        })
    }

    // ----- placement core ---------------------------------------------------

    fn build_metadata(
        &self,
        p: &Placement,
        root: &Utf8Path,
        target: &Utf8Path,
        options: Option<Value>,
    ) -> Metadata {
        Metadata {
            source: p.source.to_string(),
            dataset_type: p.dataset_type.to_string(),
            id: p.id.clone(),
            format: p.format.clone(),
            downloaded_at: iso_timestamp(),
            tool: format!("kira-bm/{}", env!("CARGO_PKG_VERSION")),
            resolved_path: Store::relativize(root, target),
            options,
        }
    }

    fn write_store_metadata(
        &self,
        p: &Placement,
        root: &Utf8Path,
        target: &Utf8Path,
        options: Option<Value>,
    ) -> Result<(), KiraError> {
        let meta = self.build_metadata(p, root, target, options);
        let path = Store::metadata_path_in(root, p.dataset_type, &p.id, p.format.as_deref());
        Store::write_metadata(&path, &meta)
    }

    /// Places files from `source` (file + siblings, or directory) at `target`.
    fn place(kind: TargetKind, source: &Utf8Path, target: &Utf8Path) -> Result<(), KiraError> {
        match kind {
            TargetKind::Dir => Store::copy_dir_atomic(source, target),
            TargetKind::File => {
                Store::copy_file_atomic(source, target)?;
                let (Some(src_dir), Some(dst_dir)) = (source.parent(), target.parent()) else {
                    return Ok(());
                };
                for entry in fs::read_dir(src_dir.as_std_path())
                    .map_err(fs_err)?
                    .flatten()
                {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if name.starts_with("metadata") && entry.path().is_file() {
                        let from = Utf8PathBuf::from_path_buf(entry.path())
                            .map_err(|_| fs_err("non-utf8 path"))?;
                        Store::copy_file_atomic(&from, &dst_dir.join(&name))?;
                    }
                }
                Ok(())
            }
        }
    }

    /// The common project/cache/download flow shared by every dataset type.
    fn prepare_publication(
        &self,
        p: &Placement,
        opts: Option<Value>,
        candidate: &Utf8Path,
        locked: bool,
    ) -> Result<Option<crate::publication::Publication>, KiraError> {
        if locked {
            return Ok(None);
        }
        let metadata = self.build_metadata(p, self.store.project_root(), &p.project_target, opts);
        crate::publication::Publication::prepare(
            &self.store,
            metadata,
            candidate,
            &p.project_target,
        )
        .map(Some)
    }

    fn finish_publication(
        &self,
        p: &Placement,
        opts: Option<Value>,
        publication: Option<crate::publication::Publication>,
    ) -> Result<(), KiraError> {
        if let Some(publication) = publication {
            let path = Lockfile::project_path(self.store.project_root());
            let mut lock = Lockfile::load(&path)?;
            publication.commit(&self.store, &mut lock)?;
            lock.save(&path)?;
            publication.clear(&self.store)
        } else {
            self.write_store_metadata(p, self.store.project_root(), &p.project_target, opts)
        }
    }

    fn materialize<F>(
        &self,
        mut p: Placement,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
        produce: F,
    ) -> Result<FetchItemResult, KiraError>
    where
        F: FnOnce(&Utf8Path) -> Result<Produced, KiraError>,
    {
        emit(sink, format!("phase=Resolve; {} {}", p.dataset_type, p.id));
        let (_cache_guard, _dataset_guard) = if !options.dry_run && !options.no_cache {
            let cache = self.store.lock_cache(true)?;
            let dataset = self.store.lock_dataset(p.dataset_type, &p.id)?;
            (Some(cache), Some(dataset))
        } else {
            (None, None)
        };
        let lock = options
            .locked
            .then(|| Lockfile::load_required(&Lockfile::project_path(self.store.project_root())))
            .transpose()?;
        let expected = lock
            .as_ref()
            .map(|lock| {
                lock.get(p.dataset_type, &p.id, p.format.as_deref())
                    .ok_or_else(|| {
                        KiraError::VerifyFailed(format!(
                            "{} is absent from the lockfile",
                            Lockfile::key(p.dataset_type, &p.id, p.format.as_deref()),
                        ))
                    })
            })
            .transpose()?;
        if p.dataset_type == "srr" {
            let legacy_project = p.project_target.with_file_name(&p.id);
            let locked_legacy = expected.is_some_and(|entry| {
                Lockfile::resolve_entry_path(self.store.project_root(), entry)
                    == legacy_project.as_std_path()
            });
            if locked_legacy
                || (expected.is_none()
                    && !p.project_target.exists()
                    && has_file_with_suffix(&legacy_project, p.required_suffix.as_deref()))
            {
                p.project_target = legacy_project;
            }
            let legacy_cache = p.cache_target.with_file_name(&p.id);
            if !options.no_cache
                && !p.cache_target.exists()
                && has_file_with_suffix(&legacy_cache, p.required_suffix.as_deref())
            {
                p.cache_target = legacy_cache;
            }
        }
        if let Some(entry) = expected
            && Lockfile::resolve_entry_path(self.store.project_root(), entry)
                != p.project_target.as_std_path()
        {
            return Err(KiraError::VerifyFailed(format!(
                "{}: locked path differs from the requested destination",
                p.id
            )));
        }
        if !options.dry_run && p.kind == TargetKind::Dir {
            crate::store::recover_directory_backup(p.project_target.as_std_path())
                .map_err(fs_err)?;
            if !options.no_cache {
                crate::store::recover_directory_backup(p.cache_target.as_std_path())
                    .map_err(fs_err)?;
            }
        }
        let digest_matches = |path: &Utf8Path| {
            expected.is_none_or(|entry| {
                crate::verify::artifact_digest(path.as_std_path(), entry)
                    .is_ok_and(|digest| digest == entry.digest)
            })
        };
        let project_meta = Store::find_metadata(
            self.store.project_root(),
            p.dataset_type,
            &p.id,
            p.format.as_deref(),
        );
        let cache_meta = if options.no_cache {
            None
        } else {
            Store::find_metadata(
                self.store.cache_root(),
                p.dataset_type,
                &p.id,
                p.format.as_deref(),
            )
        };
        let can_reuse = |path: &Utf8Path, metadata: Option<&Metadata>| {
            path.exists()
                && has_file_with_suffix(path, p.required_suffix.as_deref())
                && options_match(
                    metadata
                        .and_then(|m| m.options.as_ref())
                        .or_else(|| expected.and_then(|entry| entry.options.as_ref())),
                    p.request_options.as_ref(),
                )
                && digest_matches(path)
        };
        let project_exists = !options.force && can_reuse(&p.project_target, project_meta.as_ref());
        let cache_exists =
            !options.force && !options.no_cache && can_reuse(&p.cache_target, cache_meta.as_ref());

        if options.dry_run {
            let action = if project_exists {
                "project"
            } else if cache_exists {
                "cache"
            } else if options.offline {
                return Err(KiraError::VerifyFailed(format!(
                    "{}: no matching local artifact",
                    p.id
                )));
            } else {
                "dry-run"
            };
            let mut item = item_result(&p, action, true, cache_exists || !options.no_cache);
            item.options = p.request_options.clone();
            return Ok(item);
        }

        self.store.ensure_project_root()?;
        if project_exists {
            emit(sink, "phase=Store; already in project store");
            if let Some(entry) = expected
                && project_meta.is_none()
            {
                self.write_store_metadata(
                    &p,
                    self.store.project_root(),
                    &p.project_target,
                    entry.options.clone(),
                )?;
            }
            if cache_exists {
                Store::touch_last_used(cache_dir_of(&p).as_std_path());
            }
            let mut item = item_result(&p, "project", true, cache_exists);
            item.options = project_meta.as_ref().and_then(|m| m.options.clone());
            item.release = project_meta
                .as_ref()
                .and_then(|m| m.options.as_ref())
                .and_then(|o| o.get("release"))
                .and_then(|v| v.as_str())
                .map(str::to_string);
            return Ok(item);
        }

        if cache_exists {
            emit(sink, "phase=Store; using cached dataset");
            let opts = cache_meta
                .as_ref()
                .and_then(|m| m.options.clone())
                .or_else(|| expected.and_then(|entry| entry.options.clone()));
            let publication =
                self.prepare_publication(&p, opts.clone(), &p.cache_target, options.locked)?;
            Self::place(p.kind, &p.cache_target, &p.project_target)?;
            self.finish_publication(&p, opts.clone(), publication)?;
            Store::touch_last_used(cache_dir_of(&p).as_std_path());
            let mut item = item_result(&p, "cache", true, true);
            item.release = opts
                .as_ref()
                .and_then(|o| o.get("release"))
                .and_then(|v| v.as_str())
                .map(str::to_string);
            item.options = opts;
            return Ok(item);
        }

        if options.offline {
            return Err(KiraError::VerifyFailed(format!(
                "{}: no matching local artifact",
                p.id
            )));
        }

        emit(sink, "phase=Prepare; preparing download");
        let temp_dir = tempfile::Builder::new()
            .prefix(&format!("kira-bm-{}-", p.dataset_type))
            .tempdir_in(self.store.project_root().as_std_path())
            .map_err(fs_err)?;
        let temp_root = Utf8PathBuf::from_path_buf(temp_dir.path().to_path_buf())
            .map_err(|_| fs_err("invalid temp dir"))?;
        let staging = match p.kind {
            TargetKind::Dir => {
                let dir = temp_root.join("dataset");
                fs::create_dir_all(dir.as_std_path()).map_err(fs_err)?;
                dir
            }
            TargetKind::File => temp_root.join(p.project_target.file_name().unwrap_or("data")),
        };

        emit(sink, "phase=Fetch; downloading");
        let start = std::time::Instant::now();
        let produced = produce(&staging)?;
        if !digest_matches(&staging) {
            return Err(KiraError::VerifyFailed(format!(
                "{}: downloaded content differs from the lockfile",
                p.id
            )));
        }
        emit(
            sink,
            format!(
                "{}.response latency_ms={}",
                p.source,
                start.elapsed().as_millis()
            ),
        );
        let mut all_options = merge_options(p.request_options.clone(), produced.options.clone());
        if let Some(release) = &produced.release {
            all_options = merge_options(all_options, Some(json!({ "release": release })));
        }

        let publication =
            self.prepare_publication(&p, all_options.clone(), &staging, options.locked)?;
        emit(sink, "phase=Store; writing files");
        match p.kind {
            TargetKind::Dir => {
                atomic_rename_dir(staging.as_std_path(), p.project_target.as_std_path())
                    .map_err(fs_err)?;
            }
            TargetKind::File => {
                if let Some(parent) = p.project_target.parent() {
                    fs::create_dir_all(parent.as_std_path()).map_err(fs_err)?;
                }
                Store::move_file(staging.as_std_path(), p.project_target.as_std_path())?;
                if let Some(dst_dir) = p.project_target.parent() {
                    for entry in fs::read_dir(temp_root.as_std_path())
                        .map_err(fs_err)?
                        .flatten()
                    {
                        if entry.path().is_file() {
                            let name = entry.file_name().to_string_lossy().to_string();
                            Store::move_file(&entry.path(), dst_dir.join(&name).as_std_path())?;
                        }
                    }
                }
            }
        }
        self.finish_publication(&p, all_options.clone(), publication)?;

        let mut cached = false;
        if !options.no_cache {
            Self::place(p.kind, &p.project_target, &p.cache_target)?;
            self.write_store_metadata(
                &p,
                self.store.cache_root(),
                &p.cache_target,
                all_options.clone(),
            )?;
            Store::touch_last_used(cache_dir_of(&p).as_std_path());
            cached = true;
        }

        let mut item = item_result(&p, "download", true, cached);
        item.release = produced.release;
        item.options = all_options;
        Ok(item)
    }

    // ----- dataset producers ------------------------------------------------

    fn fetch_protein(
        &self,
        id: ProteinId,
        format: ProteinFormat,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        let placement = Placement {
            dataset_type: "protein",
            id: id.as_str().to_string(),
            format: Some(format.to_string()),
            source: "rcsb",
            kind: TargetKind::File,
            project_target: self.store.project_protein_path(&id, format),
            cache_target: self.store.cache_protein_path(&id, format),
            request_options: None,
            required_suffix: None,
        };
        self.materialize(placement, options, sink, |staging| {
            emit(sink, "rcsb.request");
            self.rcsb
                .download_structure(&id, format, staging.as_std_path())?;
            let dir = staging
                .parent()
                .ok_or_else(|| fs_err("invalid staging path"))?;
            let mut release = None;
            match self.rcsb.fetch_metadata(&id) {
                Ok(mut rcsb_meta) => {
                    rcsb_meta.source_structure_url =
                        crate::rcsb::RcsbHttpClient::structure_url(&id, format);
                    release = rcsb_meta.release_date.clone();
                    write_json(
                        dir.join("metadata.json").as_std_path(),
                        &RcsbMetadataFile::from(&rcsb_meta),
                    )?;
                    write_json(
                        dir.join("metadata.raw.json").as_std_path(),
                        &rcsb_meta.raw_json,
                    )?;
                }
                Err(err) => {
                    // The structure itself is what matters; keep going without
                    // the entry record but say so.
                    emit(
                        sink,
                        format!("warning: RCSB metadata unavailable for {id}: {err}"),
                    );
                }
            }
            Ok(Produced {
                options: Some(json!({ "source_urls": [crate::rcsb::RcsbHttpClient::structure_url(&id, format)] })),
                release,
            })
        })
    }

    fn fetch_genome(
        &self,
        accession: GenomeAccession,
        include: Vec<String>,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        let include = normalize_include(include);
        let package_url = crate::ncbi::genome_package_url(&accession, &include)?;
        let variant = crate::config::genome_include_variant(&include);
        let leaf = format!("{accession}.{variant}");
        let placement = Placement {
            dataset_type: "genome",
            id: accession.as_str().to_string(),
            format: Some(variant),
            source: "ncbi",
            kind: TargetKind::Dir,
            project_target: self
                .store
                .project_genome_dir(&accession)
                .with_file_name(&leaf),
            cache_target: self
                .store
                .cache_genome_dir(&accession)
                .with_file_name(&leaf),
            request_options: Some(json!({ "include": include })),
            required_suffix: None,
        };
        self.materialize(placement, options, sink, |staging| {
            let zip_path = staging
                .parent()
                .ok_or_else(|| fs_err("invalid staging path"))?
                .join("dataset.zip");
            emit(sink, "ncbi.request");
            let download = self
                .ncbi
                .download_genome(&accession, &include, zip_path.as_std_path())?;
            if !zip_path.as_std_path().exists() {
                return Err(KiraError::Filesystem(format!(
                    "genome download missing file: {zip_path}"
                )));
            }
            if !download.is_zip {
                return Err(KiraError::NcbiHttp(
                    "expected genome download to be a zip archive (NCBI Datasets returned something else)"
                        .to_string(),
                ));
            }
            emit(sink, "phase=Verify; validating package");
            crate::fs_util::validate_zip(zip_path.as_std_path())?;
            crate::fs_util::extract_zip(zip_path.as_std_path(), staging.as_std_path())?;
            let _ = fs::remove_file(zip_path.as_std_path());
            let md5 = crate::fs_util::verify_embedded_md5sums(staging.as_std_path())?;
            Ok(Produced {
                options: Some(json!({
                    "md5_verified_files": md5.as_ref().map(|r| r.verified),
                    "source_urls": [package_url],
                })),
                release: accession.version().map(|v| v.to_string()),
            })
        })
    }

    fn fetch_srr(
        &self,
        id: SrrId,
        format: SrrFormat,
        paired_hint: bool,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        let placement = Placement {
            dataset_type: "srr",
            id: id.as_str().to_string(),
            format: Some(format.to_string()),
            source: "sra",
            kind: TargetKind::Dir,
            project_target: self
                .store
                .project_srr_dir(&id)
                .with_file_name(format!("{id}.{format}")),
            cache_target: self
                .store
                .cache_srr_dir(&id)
                .with_file_name(format!("{id}.{format}")),
            request_options: paired_hint.then(|| json!({ "paired": true })),
            required_suffix: Some(format!(".{format}.gz")),
        };
        self.materialize(placement, options, sink, |staging| {
            let work = staging
                .parent()
                .ok_or_else(|| fs_err("invalid staging path"))?
                .join("raw");
            fs::create_dir_all(work.as_std_path()).map_err(fs_err)?;

            // 1. ENA mirrors most runs as fastq.gz with MD5 sums: no SRA
            //    Toolkit needed. 2. Fall back to prefetch + fasterq-dump.
            let mut source = "sra-toolkit";
            let mut source_urls = Vec::new();
            let mut raw_files: Vec<PathBuf> = Vec::new();
            if let Some(ena) = &self.ena {
                emit(sink, "ena.request");
                match ena.list_fastq(&id) {
                    Ok(report) if !report.files.is_empty() => {
                        raw_files = ena.download_report(&id, &report, work.as_std_path())?;
                        source_urls = report.files.into_iter().map(|file| file.url).collect();
                        source = "ena";
                    }
                    Ok(_) => emit(
                        sink,
                        format!("ENA has no FASTQ for {id}; using SRA Toolkit"),
                    ),
                    Err(err) => emit(
                        sink,
                        format!("warning: ENA lookup failed ({err}); using SRA Toolkit"),
                    ),
                }
            }
            if raw_files.is_empty() {
                emit(sink, "ncbi.request");
                source = "sra-toolkit";
                source_urls = vec![format!("https://www.ncbi.nlm.nih.gov/sra/{id}")];
                raw_files = self
                    .srr
                    .download_fastq(&id, paired_hint, work.as_std_path())?;
            }
            if raw_files.is_empty() {
                return Err(KiraError::SrrConversion(format!(
                    "no FASTQ files produced for {id}"
                )));
            }

            emit(sink, "phase=Verify; validating package");
            let layout = checked_fastq_layout(&raw_files)?;
            if paired_hint && !layout.is_paired() {
                return Err(KiraError::SrrConversion(format!(
                    "{id} was requested as paired-end but only a single FASTQ was produced"
                )));
            }
            let paired = layout.is_paired();
            let outputs = normalize_fastq(&layout, format, staging.as_std_path())?;
            let _ = fs::remove_dir_all(work.as_std_path());

            let metadata = SrrMetadataFile {
                registry: source.to_string(),
                dataset_type: "srr".to_string(),
                accession: id.as_str().to_string(),
                format: format.to_string(),
                paired,
                files: outputs.iter().map(|(n, _)| n.clone()).collect(),
                downloaded_at: iso_timestamp(),
                tools: self.srr.tool_info(),
                conversion: (format == SrrFormat::Fasta).then(|| "fastq_to_fasta".to_string()),
            };
            write_json(staging.join("metadata.json").as_std_path(), &metadata)?;
            Ok(Produced {
                options: Some(
                    json!({ "paired": paired, "source": source, "source_urls": source_urls }),
                ),
                release: None,
            })
        })
    }

    fn fetch_uniprot(
        &self,
        id: UniprotId,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        let placement = Placement {
            dataset_type: "uniprot",
            id: id.as_str().to_string(),
            format: None,
            source: "uniprot",
            kind: TargetKind::Dir,
            project_target: self.store.project_uniprot_dir(&id),
            cache_target: self.store.cache_uniprot_dir(&id),
            request_options: None,
            required_suffix: None,
        };
        self.materialize(placement, options, sink, |staging| {
            emit(sink, "uniprot.request");
            let record = self.uniprot.fetch(&id)?;
            fs::write(
                staging.join(format!("{}.fasta", id.as_str())).as_std_path(),
                record.fasta.as_bytes(),
            )
            .map_err(fs_err)?;
            write_json(
                staging.join("metadata.json").as_std_path(),
                &record.metadata,
            )?;
            write_json(staging.join("raw.json").as_std_path(), &record.raw_json)?;
            let version = record
                .raw_json
                .pointer("/entryAudit/entryVersion")
                .and_then(|v| v.as_u64())
                .map(|v| v.to_string());
            Ok(Produced {
                options: Some(json!({
                    "isoform": id.is_isoform(),
                    "source_urls": [
                        crate::uniprot::UniprotHttpClient::metadata_url(&id),
                        crate::uniprot::UniprotHttpClient::fasta_url(&id),
                    ],
                })),
                release: version,
            })
        })
    }

    fn fetch_expression(
        &self,
        accession: GeoSeriesAccession,
        tenx: bool,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        let (dataset_type, project_target, cache_target) = if tenx {
            (
                "expression10x",
                self.store.project_expression10x_dir(&accession),
                self.store.cache_expression10x_dir(&accession),
            )
        } else {
            (
                "expression",
                self.store.project_expression_dir(&accession),
                self.store.cache_expression_dir(&accession),
            )
        };
        let request_options = (!tenx).then(|| json!({ "samples": options.geo_samples }));
        let placement = Placement {
            dataset_type,
            id: accession.as_str().to_string(),
            format: None,
            source: "geo",
            kind: TargetKind::Dir,
            project_target,
            cache_target,
            request_options,
            required_suffix: None,
        };
        let geo_samples = options.geo_samples;
        self.materialize(placement, options, sink, |staging| {
            let metadata_dir = staging.join("metadata");
            fs::create_dir_all(metadata_dir.as_std_path()).map_err(fs_err)?;
            let soft_path = metadata_dir.join("geo_soft.txt");
            emit(sink, "geo.request");
            self.geo.fetch_soft(&accession, soft_path.as_std_path())?;
            let soft: SoftSummary = parse_soft_file(soft_path.as_std_path())?;

            let (urls, bundles, samples_included) = if tenx {
                let candidates = soft.all_urls();
                let bundles = detect_10x_bundles(&candidates);
                if bundles.is_empty() {
                    return Err(KiraError::GeoResolution(format!(
                        "no 10x bundle (matrix.mtx.gz + barcodes.tsv.gz + features/genes.tsv.gz) among {} supplementary files of {accession}",
                        candidates.len()
                    )));
                }
                let urls: Vec<String> =
                    bundles.iter().flat_map(|b| b.urls.iter().cloned()).collect();
                (unique_sorted(urls), bundles, true)
            } else {
                let mut urls = soft.series_files.clone();
                let mut samples = false;
                if geo_samples || urls.is_empty() {
                    urls.extend(soft.sample_urls());
                    samples = !soft.sample_files.is_empty();
                }
                (unique_sorted(urls), Vec::new(), samples)
            };
            if urls.is_empty() {
                return Err(KiraError::GeoResolution(format!(
                    "GEO series {accession} has no supplementary files"
                )));
            }

            let plan: Vec<(String, String)> =
                urls.iter().map(|u| (u.clone(), geo_relative_path(u))).collect();
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(download_jobs())
                .build()
                .map_err(fs_err)?;
            let files: Vec<String> = pool.install(|| {
                plan.par_iter()
                    .map(|(url, rel)| -> Result<String, KiraError> {
                        let dest = staging.join(rel);
                        self.geo.download_url(url, dest.as_std_path())?;
                        Ok(rel.clone())
                    })
                    .collect::<Result<Vec<_>, _>>()
            })?;

            let meta = ExpressionMetadataFile {
                registry: "geo".to_string(),
                dataset_type: dataset_type.to_string(),
                accession: accession.as_str().to_string(),
                organism: soft.organism.clone(),
                bundle_format: tenx.then(|| "10x".to_string()),
                n_bundles: tenx.then_some(bundles.len()),
                bundles: bundles.iter().map(TenxBundle::from_urls).collect::<Result<_, _>>()?,
                samples_included,
                files: unique_sorted(files),
                downloaded_at: iso_timestamp(),
            };
            write_json(metadata_dir.join("metadata.json").as_std_path(), &meta)?;
            let mut source_urls = vec![crate::geo::GeoHttpClient::soft_url(&accession)];
            source_urls.extend(urls.iter().map(|url| crate::geo::GeoHttpClient::normalize_url(url)));
            Ok(Produced {
                options: Some(json!({ "samples_included": samples_included, "n_files": meta.files.len(), "source_urls": source_urls })),
                release: None,
            })
        })
    }

    fn fetch_knowledge(
        &self,
        spec: DatasetSpecifier,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        let name = spec.id();
        let dataset_type: &'static str = match &spec {
            DatasetSpecifier::Go(_) => "go",
            DatasetSpecifier::Kegg => "kegg",
            DatasetSpecifier::Reactome => "reactome",
            other => {
                return Err(KiraError::InvalidKnowledgeSpecifier(other.to_string()));
            }
        };
        let placement = Placement {
            dataset_type,
            id: name.clone(),
            format: None,
            source: dataset_type,
            kind: TargetKind::Dir,
            project_target: self.store.project_kb_dir(&name),
            cache_target: self.store.cache_kb_dir(&name),
            request_options: None,
            required_suffix: None,
        };
        self.materialize(placement, options, sink, |dir| {
            emit(sink, format!("{dataset_type}.request"));
            let (meta, release) = match &spec {
                DatasetSpecifier::Go(pinned) => {
                    let obo_path = dir.join("go-basic.obo");
                    let header = self
                        .knowledge
                        .download_go(pinned.as_deref(), obo_path.as_std_path())?;
                    let (version, release_date) = parse_go_header(&header);
                    let release = pinned.clone().or(version.clone());
                    let url = match pinned {
                        Some(r) => go_release_url(r),
                        None => GO_CURRENT_URL.to_string(),
                    };
                    (
                        KnowledgeMetadataFile {
                            registry: "go".to_string(),
                            dataset_type: "go".to_string(),
                            version,
                            release_date,
                            source_urls: vec![url],
                            license: None,
                            downloaded_at: iso_timestamp(),
                        },
                        release,
                    )
                }
                DatasetSpecifier::Kegg => {
                    self.knowledge
                        .download_kegg_pathways(dir.join("pathway_list.txt").as_std_path())?;
                    self.knowledge
                        .download_kegg_pathway_links(dir.join("pathway_ko.txt").as_std_path())?;
                    let release = self.knowledge.kegg_release().unwrap_or(None);
                    (
                        KnowledgeMetadataFile {
                            registry: "kegg".to_string(),
                            dataset_type: "kegg".to_string(),
                            version: release.clone(),
                            release_date: None,
                            source_urls: vec![
                                KEGG_PATHWAY_LIST_URL.to_string(),
                                KEGG_PATHWAY_KO_URL.to_string(),
                            ],
                            license: Some(KEGG_LICENSE_NOTE.to_string()),
                            downloaded_at: iso_timestamp(),
                        },
                        release,
                    )
                }
                _ => {
                    self.knowledge.download_reactome_pathways(
                        dir.join("ReactomePathways.txt").as_std_path(),
                    )?;
                    self.knowledge.download_reactome_mappings(
                        dir.join("UniProt2Reactome.txt").as_std_path(),
                    )?;
                    let release = self.knowledge.reactome_version().unwrap_or(None);
                    (
                        KnowledgeMetadataFile {
                            registry: "reactome".to_string(),
                            dataset_type: "reactome".to_string(),
                            version: release.clone(),
                            release_date: None,
                            source_urls: vec![
                                REACTOME_PATHWAYS_URL.to_string(),
                                REACTOME_UNIPROT_URL.to_string(),
                            ],
                            license: None,
                            downloaded_at: iso_timestamp(),
                        },
                        release,
                    )
                }
            };
            write_json(dir.join("metadata.json").as_std_path(), &meta)?;
            Ok(Produced {
                options: Some(json!({ "source_urls": meta.source_urls })),
                release,
            })
        })
    }

    fn fetch_alphafold(
        &self,
        id: UniprotId,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        let client = self.alphafold.as_ref().ok_or_else(|| KiraError::Provider {
            provider: "AlphaFold DB".to_string(),
            message: "client not configured".to_string(),
        })?;
        let placement = Placement {
            dataset_type: "alphafold",
            id: id.as_str().to_string(),
            format: None,
            source: "alphafold",
            kind: TargetKind::Dir,
            project_target: self.store.project_alphafold_dir(&id),
            cache_target: self.store.cache_alphafold_dir(&id),
            request_options: None,
            required_suffix: None,
        };
        self.materialize(placement, options, sink, |dir| {
            emit(sink, "alphafold.request");
            let models = client.fetch_models(&id)?;
            if models.is_empty() {
                return Err(KiraError::Provider {
                    provider: "AlphaFold DB".to_string(),
                    message: format!("no predicted model for {id}"),
                });
            }
            let mut files = Vec::new();
            let mut source_urls = vec![crate::providers::alphafold::AlphafoldHttpClient::api_url(
                &id,
            )];
            for model in &models {
                for (url, ext) in [
                    (&model.cif_url, "cif"),
                    (&model.pdb_url, "pdb"),
                    (&model.pae_url, "pae.json"),
                ] {
                    let Some(url) = url else { continue };
                    let name = format!("{}-model_v{}.{ext}", model.model_entity_id, model.version);
                    client.download(url, dir.join(&name).as_std_path())?;
                    files.push(name);
                    source_urls.push(url.to_owned());
                }
            }
            let version = models.iter().map(|m| m.version).max().unwrap_or(0);
            write_json(
                dir.join("metadata.json").as_std_path(),
                &json!({
                    "registry": "alphafold",
                    "accession": id.as_str(),
                    "version": version,
                    "models": models,
                    "files": files,
                    "downloaded_at": iso_timestamp(),
                }),
            )?;
            Ok(Produced {
                options: Some(json!({ "fragments": models.len(), "source_urls": source_urls })),
                release: Some(format!("v{version}")),
            })
        })
    }

    fn fetch_ensembl(
        &self,
        spec: crate::domain::EnsemblSpecies,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        let client = self.ensembl.as_ref().ok_or_else(|| KiraError::Provider {
            provider: "Ensembl".to_string(),
            message: "client not configured".to_string(),
        })?;
        if spec.release() == 0 {
            return Err(KiraError::InvalidEnsemblSpecies(
                "Ensembl species must include a release, e.g. ensembl:homo_sapiens@113".to_string(),
            ));
        }
        let placement = Placement {
            dataset_type: "ensembl",
            id: spec.as_canonical(),
            format: None,
            source: "ensembl",
            kind: TargetKind::Dir,
            project_target: self
                .store
                .project_ensembl_dir(spec.species(), spec.release()),
            cache_target: self.store.cache_ensembl_dir(spec.species(), spec.release()),
            request_options: None,
            required_suffix: None,
        };
        self.materialize(placement, options, sink, |dir| {
            emit(sink, "ensembl.request");
            let info = client.species_info_for_release(spec.species(), spec.release())?;
            let fasta = dir.join("genome.fa.gz");
            let gtf = dir.join("annotation.gtf.gz");
            let mut variant = client.download_genome_fasta(
                spec.species(),
                &info,
                spec.release(),
                fasta.as_std_path(),
            )?;
            client.download_gtf(spec.species(), &info, spec.release(), gtf.as_std_path())?;
            use crate::providers::ensembl::{FastaVariant, gtf_assembly_accession, missing_annotated_sequence};
            let mut missing = missing_annotated_sequence(fasta.as_std_path(), gtf.as_std_path())?;
            if missing.is_some() && variant == FastaVariant::PrimaryAssembly {
                client.download_toplevel(spec.species(), &info, spec.release(), fasta.as_std_path())?;
                variant = FastaVariant::Toplevel;
                missing = missing_annotated_sequence(fasta.as_std_path(), gtf.as_std_path())?;
            }
            if let Some(sequence) = missing {
                return Err(KiraError::Provider {
                    provider: "Ensembl".into(),
                    message: format!("annotation sequence {sequence} is absent from the reference FASTA"),
                });
            }
            let assembly_accession = gtf_assembly_accession(gtf.as_std_path())?
                .or(info.assembly_accession);
            let source_urls = [
                crate::providers::ensembl::fasta_url(spec.species(), &info.assembly, spec.release(), variant),
                crate::providers::ensembl::gtf_url(spec.species(), &info.assembly, spec.release()),
            ];
            write_json(
                dir.join("metadata.json").as_std_path(),
                &json!({
                    "registry": "ensembl",
                    "source_urls": source_urls,
                    "species": spec.species(),
                    "release": spec.release(),
                    "assembly": info.assembly,
                    "assembly_name": info.assembly_name,
                    "assembly_accession": assembly_accession,
                    "display_name": info.display_name,
                    "taxon_id": info.taxon_id,
                    "fasta_variant": variant.as_str(),
                    "files": ["genome.fa.gz", "annotation.gtf.gz"],
                    "downloaded_at": iso_timestamp(),
                }),
            )?;
            Ok(Produced {
                options: Some(
                    json!({ "assembly": info.assembly, "assembly_accession": assembly_accession, "fasta_variant": variant.as_str(), "source_urls": source_urls }),
                ),
                release: Some(spec.release().to_string()),
            })
        })
    }

    fn fetch_pfam(
        &self,
        id: crate::domain::PfamId,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        let client = self.pfam.as_ref().ok_or_else(|| KiraError::Provider {
            provider: "InterPro".to_string(),
            message: "client not configured".to_string(),
        })?;
        let placement = Placement {
            dataset_type: "pfam",
            id: id.as_str().to_string(),
            format: None,
            source: "pfam",
            kind: TargetKind::Dir,
            project_target: self.store.project_pfam_dir(id.as_str()),
            cache_target: self.store.cache_pfam_dir(id.as_str()),
            request_options: None,
            required_suffix: None,
        };
        self.materialize(placement, options, sink, |dir| {
            emit(sink, "pfam.request");
            let files = client.download_entry(id.as_str(), dir.as_std_path())?;
            let mut source_urls = vec![crate::providers::pfam::PfamHttpClient::entry_url(
                id.as_str(),
            )];
            if files.iter().any(|name| name.ends_with(".hmm.gz")) {
                source_urls.push(crate::providers::pfam::PfamHttpClient::hmm_url(id.as_str()));
            }
            Ok(Produced {
                options: Some(json!({ "files": files, "source_urls": source_urls })),
                release: None,
            })
        })
    }

    fn materialize_doi(
        &self,
        doi: &Doi,
        options: &FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchItemResult, KiraError> {
        emit(sink, format!("phase=Resolve; doi {}", doi.as_str()));
        if !options.dry_run {
            self.store.ensure_project_root()?;
        }

        let id = doi.as_str();
        let project_target = self.store.project_doi_dir(doi);
        let cache_target = self
            .store
            .cache_root()
            .join("doi")
            .join(project_target.file_name().expect("encoded DOI directory"));
        self.materialize(
            Placement {
                dataset_type: "doi",
                id: id.to_owned(),
                format: None,
                source: "crossref",
                kind: TargetKind::Dir,
                project_target,
                cache_target,
                request_options: None,
                required_suffix: Some("doi_resolution.json".to_owned()),
            },
            options,
            sink,
            |staging| {
                emit(sink, "phase=Fetch; resolving Crossref metadata");
                let resolver = DoiResolver::new()?;
                let resolution = resolver.resolve_with_progress(doi, |msg| emit(sink, msg))?;
                write_doi_resolution(&staging.join("doi_resolution.json"), &resolution)?;
                Ok(Produced {
                    options: Some(json!({
                        "source_urls": [format!("https://api.crossref.org/works/{id}")],
                        "resolved_targets": resolution.resolved_targets,
                    })),
                    release: None,
                })
            },
        )
    }

    fn fetch_doi(
        &self,
        doi: Doi,
        overrides: FetchOverrides,
        options: FetchOptions,
        sink: &dyn ProgressSink,
    ) -> Result<FetchResult, KiraError> {
        let provenance = self.materialize_doi(&doi, &options, sink)?;
        let resolution_path = self.store.project_doi_resolution_path(&doi);
        if options.dry_run && provenance.action != "project" {
            return Ok(FetchResult {
                items: vec![provenance],
                summary: None,
                failed: 0,
            });
        }
        let resolution = read_doi_resolution(&resolution_path)?;
        let counts = resolution
            .extracted
            .counts()
            .into_iter()
            .map(|(id_type, count)| IdCount { id_type, count })
            .collect::<Vec<_>>();
        let resolved_specifiers = resolution.resolved_specifiers()?;
        emit(
            sink,
            format!(
                "doi.resolved ids={} targets={}",
                counts.iter().map(|c| c.count).sum::<usize>(),
                resolved_specifiers.len()
            ),
        );

        let mut items = vec![provenance];
        for spec in resolved_specifiers {
            if matches!(spec, DatasetSpecifier::Doi(_)) {
                continue;
            }
            items.push(self.fetch_single(spec.into(), &overrides, &options, sink));
        }
        let failed = items.iter().filter(|i| i.error.is_some()).count();
        Ok(FetchResult {
            items,
            summary: Some(FetchSummary {
                kind: "doi".to_string(),
                doi: Some(doi.as_str().to_string()),
                id_counts: counts,
                resolved_targets: resolution.resolved_targets.len(),
                unresolved: resolution.unresolved.len(),
            }),
            failed,
        })
    }
}

impl
    App<
        crate::ncbi::NcbiHttpClient,
        crate::rcsb::RcsbHttpClient,
        crate::srr::SystemSrrClient,
        crate::uniprot::UniprotHttpClient,
        crate::geo::GeoHttpClient,
        crate::knowledge::KnowledgeHttpClient,
        crate::providers::alphafold::AlphafoldHttpClient,
        crate::providers::ensembl::EnsemblHttpClient,
        crate::providers::pfam::PfamHttpClient,
        crate::providers::ena::EnaHttpClient,
    >
{
    pub fn with_default_http_providers(store: Store) -> Result<Self, KiraError> {
        let ncbi = crate::ncbi::NcbiHttpClient::new()?;
        let rcsb = crate::rcsb::RcsbHttpClient::new()?;
        let srr = crate::srr::SystemSrrClient::new();
        let uniprot = crate::uniprot::UniprotHttpClient::new()?;
        let geo = crate::geo::GeoHttpClient::new()?;
        let knowledge = crate::knowledge::KnowledgeHttpClient::new()?;
        let alphafold = crate::providers::alphafold::AlphafoldHttpClient::new()?;
        let ensembl = crate::providers::ensembl::EnsemblHttpClient::new()?;
        let pfam = crate::providers::pfam::PfamHttpClient::new()?;
        let ena = crate::providers::ena::EnaHttpClient::new()?;
        Ok(Self::new(store, ncbi, rcsb, srr, uniprot, geo, knowledge)
            .with_alphafold(alphafold)
            .with_ensembl(ensembl)
            .with_pfam(pfam)
            .with_ena(ena))
    }
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

fn iso_timestamp() -> String {
    chrono::Utc::now().to_rfc3339()
}

/// Directory that holds the cached dataset (the file's parent for File kinds).
fn cache_dir_of(p: &Placement) -> Utf8PathBuf {
    match p.kind {
        TargetKind::Dir => p.cache_target.clone(),
        TargetKind::File => p
            .cache_target
            .parent()
            .map(|d| d.to_path_buf())
            .unwrap_or_else(|| p.cache_target.clone()),
    }
}

#[derive(Debug, Serialize)]
struct RcsbMetadataFile {
    registry: String,
    pdb_id: String,
    title: Option<String>,
    experimental_method: Option<String>,
    resolution: Option<f64>,
    deposition_date: Option<String>,
    release_date: Option<String>,
    source_urls: RcsbSourceUrls,
}

#[derive(Debug, Serialize)]
struct RcsbSourceUrls {
    structure: String,
    metadata: String,
}

impl From<&RcsbMetadata> for RcsbMetadataFile {
    fn from(value: &RcsbMetadata) -> Self {
        Self {
            registry: value.registry.clone(),
            pdb_id: value.pdb_id.clone(),
            title: value.title.clone(),
            experimental_method: value.experimental_method.clone(),
            resolution: value.resolution,
            deposition_date: value.deposition_date.clone(),
            release_date: value.release_date.clone(),
            source_urls: RcsbSourceUrls {
                structure: value.source_structure_url.clone(),
                metadata: value.source_metadata_url.clone(),
            },
        }
    }
}

#[derive(Debug, Serialize)]
struct ExpressionMetadataFile {
    registry: String,
    #[serde(rename = "type")]
    dataset_type: String,
    accession: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    organism: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bundle_format: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    n_bundles: Option<usize>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    bundles: Vec<TenxBundle>,
    samples_included: bool,
    files: Vec<String>,
    downloaded_at: String,
}

#[derive(Debug, Serialize)]
pub struct KnowledgeMetadataFile {
    registry: String,
    #[serde(rename = "type")]
    dataset_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    release_date: Option<String>,
    source_urls: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    license: Option<String>,
    downloaded_at: String,
}

#[derive(Debug, Serialize)]
struct SrrMetadataFile {
    registry: String,
    dataset_type: String,
    accession: String,
    format: String,
    paired: bool,
    files: Vec<String>,
    downloaded_at: String,
    tools: ToolInfo,
    conversion: Option<String>,
}

#[derive(Debug)]
pub struct Bundle {
    pub prefix: String,
    pub urls: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct TenxBundle {
    pub sample: String,
    pub matrix: String,
    pub barcodes: String,
    pub features: String,
}

impl TenxBundle {
    pub(crate) fn from_urls(bundle: &Bundle) -> Result<Self, KiraError> {
        let mut bundle_files = [None, None, None];
        for url in &bundle.urls {
            let path = geo_relative_path(url);
            let lowercase = path.to_ascii_lowercase();
            let name = lowercase.strip_suffix(".gz").unwrap_or(&lowercase);
            let slot = if name.ends_with("matrix.mtx") {
                0
            } else if name.ends_with("barcodes.tsv") {
                1
            } else {
                2
            };
            if let Some(previous) = &bundle_files[slot]
                && previous != &path
            {
                return Err(KiraError::GeoResolution(format!(
                    "ambiguous 10x file role in {}",
                    bundle.prefix
                )));
            }
            bundle_files[slot] = Some(path);
        }
        let [Some(matrix), Some(barcodes), Some(features)] = bundle_files else {
            return Err(KiraError::GeoResolution(format!(
                "incomplete 10x bundle {}",
                bundle.prefix
            )));
        };
        let sample = bundle.prefix.trim_start_matches('/');
        Ok(Self {
            sample: if sample.is_empty() {
                "sample".to_owned()
            } else {
                sample.to_owned()
            },
            matrix,
            barcodes,
            features,
        })
    }
}

/// Writes normalised, gzip-compressed reads into `out_dir`:
/// `reads.fastq.gz` or `reads_1.fastq.gz` / `reads_2.fastq.gz`
/// (+ `reads_unpaired.fastq.gz`), or the `.fasta.gz` equivalents.
fn normalize_fastq(
    layout: &FastqLayout,
    format: SrrFormat,
    out_dir: &Path,
) -> Result<Vec<(String, PathBuf)>, KiraError> {
    fs::create_dir_all(out_dir).map_err(fs_err)?;
    let ext = match format {
        SrrFormat::Fastq => "fastq.gz",
        SrrFormat::Fasta => "fasta.gz",
    };
    let mut plan: Vec<(&str, &PathBuf)> = Vec::new();
    if layout.is_paired() {
        plan.push(("reads_1", layout.read1.as_ref().unwrap()));
        plan.push(("reads_2", layout.read2.as_ref().unwrap()));
        if let Some(u) = &layout.unpaired {
            plan.push(("reads_unpaired", u));
        }
    } else if let Some(s) = &layout.single {
        plan.push(("reads", s));
    } else {
        return Err(KiraError::SrrConversion(
            "no usable FASTQ files".to_string(),
        ));
    }
    let mut outputs = Vec::new();
    for (stem, src) in plan {
        let name = format!("{stem}.{ext}");
        let dest = out_dir.join(&name);
        let src_is_gz = src.extension().is_some_and(|e| e == "gz");
        match format {
            SrrFormat::Fastq if src_is_gz => Store::move_file(src, &dest)?,
            SrrFormat::Fastq => gzip_file(src, &dest)?,
            SrrFormat::Fasta => fastq_to_fasta_gz(src, &dest)?,
        }
        outputs.push((name, dest));
    }
    Ok(outputs)
}

fn gzip_file(input: &Path, output: &Path) -> Result<(), KiraError> {
    let mut reader = BufReader::with_capacity(IO_BUF, fs::File::open(input).map_err(fs_err)?);
    let out = fs::File::create(output).map_err(fs_err)?;
    let mut encoder = GzEncoder::new(
        BufWriter::with_capacity(IO_BUF, out),
        Compression::new(FASTQ_GZIP_LEVEL),
    );
    std::io::copy(&mut reader, &mut encoder).map_err(fs_err)?;
    encoder.finish().map_err(fs_err)?.flush().map_err(fs_err)?;
    let _ = fs::remove_file(input);
    Ok(())
}

fn fastq_to_fasta_gz(input: &Path, output: &Path) -> Result<(), KiraError> {
    let mut reader = crate::bio::open_text_reader(input)?;
    let out = fs::File::create(output).map_err(fs_err)?;
    let mut writer = GzEncoder::new(
        BufWriter::with_capacity(IO_BUF, out),
        Compression::new(FASTQ_GZIP_LEVEL),
    );

    let mut header = Vec::new();
    let mut seq = Vec::new();
    let mut plus = Vec::new();
    let mut qual = Vec::new();
    let mut next = |buf: &mut Vec<u8>| -> Result<usize, KiraError> {
        buf.clear();
        let n = reader.read_until(b'\n', buf).map_err(fs_err)?;
        while buf.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
            buf.pop();
        }
        Ok(n)
    };
    loop {
        if next(&mut header)? == 0 {
            break;
        }
        if header.is_empty() {
            continue;
        }
        if next(&mut seq)? == 0 || next(&mut plus)? == 0 || next(&mut qual)? == 0 {
            return Err(KiraError::SrrConversion(
                "invalid FASTQ: truncated record".to_string(),
            ));
        }
        let body = header.strip_prefix(b"@").unwrap_or(&header);
        writer.write_all(b">").map_err(fs_err)?;
        writer.write_all(body).map_err(fs_err)?;
        writer.write_all(b"\n").map_err(fs_err)?;
        writer.write_all(&seq).map_err(fs_err)?;
        writer.write_all(b"\n").map_err(fs_err)?;
    }
    writer.finish().map_err(fs_err)?.flush().map_err(fs_err)?;
    let _ = fs::remove_file(input);
    Ok(())
}

fn load_details(
    dataset_type: &str,
    project: Option<&Metadata>,
    cache: Option<&Metadata>,
) -> Option<Value> {
    for meta in [project, cache].into_iter().flatten() {
        let base = Path::new(&meta.resolved_path);
        let candidates: Vec<PathBuf> = match dataset_type {
            "doi" => vec![base.join("doi_resolution.json")],
            "expression" | "expression10x" => vec![base.join("metadata").join("metadata.json")],
            "protein" => base
                .parent()
                .map(|d| vec![d.join("metadata.json")])
                .unwrap_or_default(),
            _ => vec![base.join("metadata.json")],
        };
        for path in candidates {
            if let Ok(content) = fs::read_to_string(&path)
                && let Ok(value) = serde_json::from_str::<Value>(&content)
            {
                return Some(value);
            }
        }
    }
    None
}

/// Path of a GEO supplementary file inside the dataset directory: the file
/// name after `/suppl/` (GEO prefixes every file with its accession, so the
/// flat layout is collision-free).
pub fn geo_relative_path(url: &str) -> String {
    let without_query = url.split('?').next().unwrap_or(url);
    if let Some(idx) = without_query.find("/suppl/") {
        return without_query[(idx + "/suppl/".len())..]
            .trim_start_matches('/')
            .to_string();
    }
    without_query
        .rsplit('/')
        .next()
        .unwrap_or(without_query)
        .to_string()
}

/// Groups 10x Genomics triplets by their common prefix. GEO file names are
/// prefixed with the sample accession (`GSM3660641_SC14NOR_barcodes.tsv.gz`),
/// so the suffix is matched with `ends_with`.
pub fn detect_10x_bundles(urls: &[String]) -> Vec<Bundle> {
    const SUFFIXES: &[(&str, u8)] = &[
        ("matrix.mtx.gz", 1),
        ("barcodes.tsv.gz", 2),
        ("features.tsv.gz", 4),
        ("genes.tsv.gz", 4),
        ("matrix.mtx", 1),
        ("barcodes.tsv", 2),
        ("features.tsv", 4),
        ("genes.tsv", 4),
    ];
    let mut groups: BTreeMap<String, (u8, Vec<String>)> = BTreeMap::new();
    for url in urls {
        let rel = geo_relative_path(url);
        let file_name = rel.rsplit('/').next().unwrap_or(&rel).to_ascii_lowercase();
        let Some((suffix, bit)) = SUFFIXES
            .iter()
            .find(|(s, _)| file_name.ends_with(s))
            .copied()
        else {
            continue;
        };
        let prefix = file_name[..file_name.len() - suffix.len()]
            .trim_end_matches(['_', '-', '.'])
            .to_string();
        let dir = rel
            .rsplit_once('/')
            .map(|(d, _)| d.to_string())
            .unwrap_or_default();
        let key = format!("{dir}/{prefix}");
        let entry = groups.entry(key).or_insert((0, Vec::new()));
        entry.0 |= bit;
        entry.1.push(url.clone());
    }
    groups
        .into_iter()
        .filter(|(_, (mask, _))| *mask == 0b111)
        .map(|(prefix, (_, urls))| Bundle { prefix, urls })
        .collect()
}

fn unique_sorted(mut items: Vec<String>) -> Vec<String> {
    items.sort();
    items.dedup();
    items
}

fn read_doi_resolution(path: &Utf8PathBuf) -> Result<DoiResolution, KiraError> {
    let content = fs::read_to_string(path.as_std_path()).map_err(fs_err)?;
    serde_json::from_str(&content).map_err(fs_err)
}

fn write_doi_resolution(path: &Utf8PathBuf, value: &DoiResolution) -> Result<(), KiraError> {
    let bytes = serde_json::to_vec_pretty(value).map_err(fs_err)?;
    Store::write_bytes_atomic(path, &bytes)
}

fn request_from_lock_entry(entry: &LockEntry) -> Result<DatasetRequest, KiraError> {
    let specifier = match entry.dataset_type.as_str() {
        "go" | "kegg" | "reactome" => entry.id.clone(),
        other => format!("{other}:{}", entry.id),
    };
    let mut request = DatasetRequest::from(specifier.parse::<DatasetSpecifier>()?);
    match &request.specifier {
        DatasetSpecifier::Protein(_) => {
            request.protein_format = entry
                .format
                .as_deref()
                .and_then(parse_protein_format)
                .ok_or_else(|| {
                    KiraError::VerifyFailed(format!("{}: invalid locked protein format", entry.id))
                })?;
        }
        DatasetSpecifier::Srr(_) => {
            request.srr_format = match entry.format.as_deref() {
                Some("fastq") => SrrFormat::Fastq,
                Some("fasta") => SrrFormat::Fasta,
                _ => {
                    return Err(KiraError::VerifyFailed(format!(
                        "{}: invalid locked read format",
                        entry.id
                    )));
                }
            };
        }
        DatasetSpecifier::Genome(_) => {
            request.genome_include = entry
                .options
                .as_ref()
                .and_then(|options| options.get("include"))
                .map(|include| serde_json::from_value(include.clone()))
                .transpose()
                .map_err(|err| KiraError::ConfigParse(err.to_string()))?;
        }
        _ => {}
    }
    Ok(request)
}

fn parse_protein_format(value: &str) -> Option<ProteinFormat> {
    match value.to_ascii_lowercase().as_str() {
        "cif" => Some(ProteinFormat::Cif),
        "pdb" => Some(ProteinFormat::Pdb),
        "bcif" => Some(ProteinFormat::Bcif),
        _ => None,
    }
}

fn write_config_atomic(path: &Path, config: &Config) -> Result<(), KiraError> {
    let payload = serde_json::to_vec_pretty(config).map_err(fs_err)?;
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = tempfile::Builder::new()
        .prefix(".kira-bm-cfg-")
        .tempfile_in(parent)
        .map_err(fs_err)?;
    tmp.write_all(&payload).map_err(fs_err)?;
    tmp.as_file().sync_data().map_err(fs_err)?;
    tmp.persist(path).map_err(fs_err)?;
    Ok(())
}

/// Reads a small gzip or plain text file (used by tests and `info`).
pub fn read_small_text(path: &Path) -> Result<String, KiraError> {
    let mut reader = crate::bio::open_text_reader(path)?;
    let mut text = String::new();
    reader.read_to_string(&mut text).map_err(fs_err)?;
    Ok(text)
}
