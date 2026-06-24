use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};
use miette::IntoDiagnostic;
use tracing_subscriber::EnvFilter;

use kira_biodata_manager::app::{App, FetchOptions, FetchOverrides, ProgressSinkKind};
use kira_biodata_manager::config::ConfigLoader;
use kira_biodata_manager::domain::{DatasetSpecifier, FetchFormat, ProteinFormat, SrrFormat};
use kira_biodata_manager::error::KiraError;
use kira_biodata_manager::geo::GeoClient;
use kira_biodata_manager::knowledge::KnowledgeClient;
use kira_biodata_manager::ncbi::NcbiClient;
use kira_biodata_manager::output::{JsonOutput, OutputMode};
use kira_biodata_manager::rcsb::RcsbClient;
use kira_biodata_manager::srr::{SrrClient, SrrToolStatus, SystemSrrClient};
use kira_biodata_manager::store::Store;
use kira_biodata_manager::tui::Tui;
use kira_biodata_manager::uniprot::UniprotClient;

#[derive(Parser)]
#[command(name = "kira-bm")]
#[command(about = "Reproducible bioinformatics dataset manager (npm/cargo/pip for bioinformatics)")]
#[command(version, author)]
struct Cli {
    #[arg(long, global = true)]
    non_interactive: bool,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    #[command(about = "Fetch datasets")]
    Fetch(FetchArgs),
    #[command(about = "Fetch datasets (alias of fetch)")]
    Add(FetchArgs),
    #[command(about = "List locally available datasets")]
    List,
    #[command(about = "Show dataset info")]
    Info(InfoArgs),
    #[command(about = "Clear project-local store")]
    Clear,
    #[command(about = "Generate kira-bm.json from local store")]
    Init,
    #[command(about = "Manage external tools")]
    Tools(ToolsArgs),
    #[command(about = "Verify lockfile checksums against project store")]
    Verify,
    #[command(about = "Run environment and connectivity checks")]
    Doctor,
    #[command(about = "Rebuild local SQLite index from project metadata")]
    Reindex,
    #[command(about = "Full-text search across indexed metadata")]
    Search(SearchArgs),
    #[command(about = "List cross-references for a dataset")]
    Xref(XrefArgs),
    #[command(about = "Show resolved targets for a DOI")]
    Tree(TreeArgs),
    #[command(about = "Sequence statistics for FASTA/FASTQ (gz supported)")]
    Stats(StatsArgs),
    #[command(about = "Extract region from FASTA")]
    Region(RegionArgs),
    #[command(about = "Convert between CIF and PDB")]
    Convert(ConvertArgs),
    #[command(about = "Export Snakefile / citations / Dockerfile")]
    Export(ExportArgs),
    #[command(about = "Remove project datasets not present in kira-bm.json")]
    Prune,
    #[command(about = "Garbage collect cache to a size limit (LRU)")]
    Gc(GcArgs),
    #[command(about = "Manage user settings (mirrors, credentials)")]
    Settings(SettingsArgs),
}

#[derive(Args)]
struct SearchArgs {
    query: String,
    #[arg(long, default_value_t = 25)]
    limit: usize,
}

#[derive(Args)]
struct XrefArgs {
    specifier: String,
}

#[derive(Args)]
struct TreeArgs {
    doi: String,
}

#[derive(Args)]
struct StatsArgs {
    path: String,
}

#[derive(Args)]
struct RegionArgs {
    input: String,
    region: String,
    output: String,
}

#[derive(Args)]
struct ConvertArgs {
    #[arg(long, value_enum)]
    from: ConvertFormat,
    #[arg(long, value_enum)]
    to: ConvertFormat,
    input: String,
    output: String,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum ConvertFormat {
    Cif,
    Pdb,
}

#[derive(Args)]
struct ExportArgs {
    #[arg(long, value_enum)]
    target: ExportTarget,
    #[arg(long)]
    output: String,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum ExportTarget {
    Snakemake,
    Bibtex,
    Ris,
    Dockerfile,
}

#[derive(Args)]
struct GcArgs {
    #[arg(long)]
    max_size_gb: f64,
}

#[derive(Args)]
struct SettingsArgs {
    #[command(subcommand)]
    action: SettingsAction,
}

#[derive(Subcommand)]
enum SettingsAction {
    #[command(about = "Show resolved user settings (mirrors, credential keys)")]
    Show,
    #[command(about = "Add a URL mirror prefix replacement")]
    AddMirror { from: String, to: String },
    #[command(about = "Remove a mirror by from-prefix")]
    RemoveMirror { from: String },
    #[command(about = "Set a credential (stored in user config, not env)")]
    SetCredential { key: String, value: String },
}

#[derive(Args)]
struct ToolsArgs {
    #[command(subcommand)]
    command: ToolsCommand,
}

#[derive(Subcommand)]
enum ToolsCommand {
    #[command(about = "Print instructions to install SRA Toolkit (prefetch/fasterq-dump)")]
    InstallSra,
}

#[derive(Subcommand)]
enum DataCommand {
    #[command(about = "Fetch datasets")]
    Fetch(FetchArgs),
    #[command(about = "Fetch datasets (alias of fetch)")]
    Add(FetchArgs),
    #[command(about = "List locally available datasets")]
    List,
    #[command(about = "Show dataset info")]
    Info(InfoArgs),
    #[command(about = "Clear project-local store")]
    Clear,
    #[command(about = "Generate kira-bm.json from local store")]
    Init,
}

#[derive(Args, Clone)]
struct FetchArgs {
    specifier: Option<String>,

    #[arg(long)]
    config: Option<String>,

    #[arg(long)]
    format: Option<FetchFormat>,

    #[arg(long)]
    paired: bool,

    #[arg(long)]
    force: bool,

    #[arg(long)]
    no_cache: bool,

    #[arg(long)]
    dry_run: bool,
}

#[derive(Args)]
struct InfoArgs {
    specifier: String,
}

fn main() -> ExitCode {
    if let Err(report) = run() {
        eprintln!("{report:?}");
        if let Some(kira) = report.downcast_ref::<KiraError>() {
            return ExitCode::from(map_exit_code(kira));
        }
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}

fn map_exit_code(error: &KiraError) -> u8 {
    match error {
        KiraError::DatasetNotFound(_) => 2,
        KiraError::MissingConfig => 2,
        KiraError::NcbiHttp(_)
        | KiraError::NcbiStatus { .. }
        | KiraError::RcsbHttp(_)
        | KiraError::RcsbStatus { .. }
        | KiraError::UniprotHttp(_)
        | KiraError::UniprotStatus { .. }
        | KiraError::CrossrefHttp(_)
        | KiraError::CrossrefStatus { .. }
        | KiraError::MissingTool(_)
        | KiraError::SrrConversion(_) => 3,
        KiraError::DoiResolution(_) => 2,
        _ => 1,
    }
}

fn run() -> miette::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let output_mode = if cli.non_interactive {
        OutputMode::NonInteractive
    } else {
        OutputMode::Interactive
    };

    let store = Store::new().into_diagnostic()?;

    match cli.command {
        Some(Commands::Fetch(args)) => {
            run_data_command(DataCommand::Fetch(args), store, output_mode)
        }
        Some(Commands::Add(args)) => run_data_command(DataCommand::Add(args), store, output_mode),
        Some(Commands::List) => run_data_command(DataCommand::List, store, output_mode),
        Some(Commands::Info(args)) => run_data_command(DataCommand::Info(args), store, output_mode),
        Some(Commands::Clear) => run_data_command(DataCommand::Clear, store, output_mode),
        Some(Commands::Init) => run_data_command(DataCommand::Init, store, output_mode),
        Some(Commands::Tools(args)) => run_tools(args),
        Some(Commands::Verify) => run_verify(store),
        Some(Commands::Doctor) => run_doctor(store),
        Some(Commands::Reindex) => run_reindex(store),
        Some(Commands::Search(args)) => run_search(store, args),
        Some(Commands::Xref(args)) => run_xref(store, args),
        Some(Commands::Tree(args)) => run_tree(store, args),
        Some(Commands::Stats(args)) => run_stats(args),
        Some(Commands::Region(args)) => run_region(args),
        Some(Commands::Convert(args)) => run_convert(args),
        Some(Commands::Export(args)) => run_export(store, args),
        Some(Commands::Prune) => run_prune(store),
        Some(Commands::Gc(args)) => run_gc(store, args),
        Some(Commands::Settings(args)) => run_settings(args),
        None => {
            if matches!(output_mode, OutputMode::Interactive) {
                if let Ok(resolved) = ConfigLoader::resolve(None) {
                    let app = App::with_default_http_providers(store.clone()).into_diagnostic()?;
                    let mut tui = Tui::new(ProgressSinkKind::Fetch);
                    if let SrrToolStatus::Missing { .. } = SystemSrrClient::new().tool_status() {
                        tui.note_warning(
                            "warning: SRR identifiers require the external NCBI SRA Toolkit (sratools https://github.com/ncbi/sra-tools ).",
                        );
                        tui.note_warning(
                            "warning: The toolkit is not bundled. Please install it separately if needed.",
                        );
                    }
                    let fetch_options = FetchOptions {
                        force: false,
                        no_cache: false,
                        dry_run: false,
                    };
                    let result = tui.run(move |sink| {
                        app.fetch(
                            None,
                            Some(&resolved),
                            FetchOverrides::default(),
                            fetch_options,
                            sink,
                        )
                    });
                    match result {
                        Ok(result) => {
                            tui.finish_fetch(&result)?;
                            print_fetch_summary(&result);
                            Ok(())
                        }
                        Err(err) => {
                            let mut tui = Tui::new(ProgressSinkKind::Fetch);
                            tui.note_error(&format!("error: {err}"));
                            loop {
                                let command = tui.idle_command()?;
                                let Some(command) = command else {
                                    break Ok(());
                                };
                                if command.trim_start().starts_with("tools ") {
                                    if let Err(err) = run_tools_from_line(&command) {
                                        tui.note_error(&format!("error: {err}"));
                                    }
                                    continue;
                                }
                                let data_command = match parse_tui_command(&command) {
                                    Ok(cmd) => cmd,
                                    Err(err) => {
                                        tui.note_error(&format!("error: {err}"));
                                        continue;
                                    }
                                };
                                let keep_open = matches!(
                                    data_command,
                                    DataCommand::Fetch(_) | DataCommand::Add(_)
                                );
                                if let Err(err) =
                                    run_data_command(data_command, store.clone(), output_mode)
                                {
                                    tui.note_error(&format!("error: {err}"));
                                }
                                if !keep_open {
                                    break Ok(());
                                }
                            }
                        }
                    }
                } else {
                    let mut tui = Tui::new(ProgressSinkKind::Fetch);
                    if let SrrToolStatus::Missing { .. } = SystemSrrClient::new().tool_status() {
                        tui.note_warning(
                            "warning: SRR identifiers require the external NCBI SRA Toolkit (sratools https://github.com/ncbi/sra-tools ).",
                        );
                        tui.note_warning(
                            "warning: The toolkit is not bundled. Please install it separately if needed.",
                        );
                    }
                    loop {
                        let command = tui.idle_command()?;
                        let Some(command) = command else {
                            break Ok(());
                        };
                        if command.trim_start().starts_with("tools ") {
                            run_tools_from_line(&command)?;
                            continue;
                        }
                        let data_command = match parse_tui_command(&command) {
                            Ok(cmd) => cmd,
                            Err(err) => {
                                tui.note_error(&format!("error: {err}"));
                                continue;
                            }
                        };
                        let keep_open =
                            matches!(data_command, DataCommand::Fetch(_) | DataCommand::Add(_));
                        if let Err(err) = run_data_command(data_command, store.clone(), output_mode)
                        {
                            tui.note_error(&format!("error: {err}"));
                        }
                        if !keep_open {
                            break Ok(());
                        }
                    }
                }
            } else {
                Err(miette::Report::msg(
                    "command required (try `kira-bm --help`)",
                ))
            }
        }
    }
}

fn run_data_command(
    command: DataCommand,
    store: Store,
    output_mode: OutputMode,
) -> miette::Result<()> {
    match command {
        DataCommand::Fetch(args) | DataCommand::Add(args) => {
            let app = App::with_default_http_providers(store).into_diagnostic()?;
            run_fetch(args, app, output_mode)
        }
        DataCommand::List => {
            let app = App::new(
                store,
                NopNcbi,
                NopRcsb,
                NopSrr,
                NopUniprot,
                NopGeo,
                NopKnowledge,
            );
            run_list(app, output_mode)
        }
        DataCommand::Info(args) => {
            let app = App::new(
                store,
                NopNcbi,
                NopRcsb,
                NopSrr,
                NopUniprot,
                NopGeo,
                NopKnowledge,
            );
            run_info(args, app, output_mode)
        }
        DataCommand::Clear => {
            let app = App::new(
                store,
                NopNcbi,
                NopRcsb,
                NopSrr,
                NopUniprot,
                NopGeo,
                NopKnowledge,
            );
            run_clear(app, output_mode)
        }
        DataCommand::Init => {
            let app = App::new(
                store,
                NopNcbi,
                NopRcsb,
                NopSrr,
                NopUniprot,
                NopGeo,
                NopKnowledge,
            );
            run_init(app, output_mode)
        }
    }
}

fn print_fetch_summary(result: &kira_biodata_manager::app::FetchResult) {
    let green = "\x1b[32m";
    let yellow = "\x1b[33m";
    let cyan = "\x1b[36m";
    let red = "\x1b[31m";
    let reset = "\x1b[0m";

    println!("{cyan}📦 KIRA-BM summary{reset}");
    println!(
        "{green}✅ Downloaded datasets: {}{reset}",
        result.items.len()
    );
    println!("{yellow}⚠️ Errors: 0{reset}");

    for item in &result.items {
        let action = item.action.as_str();
        let (icon, color) = if action.contains("cache") {
            ("♻️", green)
        } else if action.contains("download") || action.contains("fetched") {
            ("⬇️", cyan)
        } else {
            ("•", yellow)
        };
        println!(
            "{color}{icon} {} {} ({}){reset}",
            item.dataset_type, item.id, action
        );
        if let Some(path) = &item.project_path {
            println!("{color}   📁 project: {path}{reset}");
        }
        if let Some(path) = &item.cache_path {
            println!("{color}   🗃️  cache: {path}{reset}");
        }
    }

    let _ = red;
}

fn parse_tui_command(input: &str) -> miette::Result<DataCommand> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(miette::Report::msg("empty command"));
    }

    let mut parts: Vec<&str> = trimmed.split_whitespace().collect();
    if parts.first().map(|v| *v == "kira-bm").unwrap_or(false) {
        parts.remove(0);
    }

    if parts.is_empty() {
        return Ok(DataCommand::Fetch(FetchArgs {
            specifier: None,
            config: None,
            format: None,
            paired: false,
            force: false,
            no_cache: false,
            dry_run: false,
        }));
    }

    let command = parts[0];
    let rest = &parts[1..];

    match command {
        "fetch" | "add" => Ok(DataCommand::Fetch(FetchArgs {
            specifier: rest.first().map(|s| s.to_string()),
            config: None,
            format: None,
            paired: false,
            force: false,
            no_cache: false,
            dry_run: false,
        })),
        "list" => Ok(DataCommand::List),
        "info" => {
            let spec = rest
                .first()
                .ok_or_else(|| miette::Report::msg("info requires a specifier"))?;
            Ok(DataCommand::Info(InfoArgs {
                specifier: spec.to_string(),
            }))
        }
        "clear" => Ok(DataCommand::Clear),
        "init" => Ok(DataCommand::Init),
        _ => {
            if command.contains(':') || matches!(command, "go" | "kegg" | "reactome") {
                Ok(DataCommand::Fetch(FetchArgs {
                    specifier: Some(command.to_string()),
                    config: None,
                    format: None,
                    paired: false,
                    force: false,
                    no_cache: false,
                    dry_run: false,
                }))
            } else {
                Err(miette::Report::msg("unknown command"))
            }
        }
    }
}

#[derive(Clone, Copy)]
struct NopNcbi;
struct NopRcsb;
struct NopSrr;
struct NopUniprot;
struct NopGeo;
struct NopKnowledge;

impl NcbiClient for NopNcbi {
    fn download_protein(
        &self,
        _id: &kira_biodata_manager::domain::ProteinId,
        _format: kira_biodata_manager::domain::ProteinFormat,
        _destination: &std::path::Path,
    ) -> Result<kira_biodata_manager::ncbi::DownloadInfo, KiraError> {
        Err(KiraError::NcbiHttp(
            "NCBI client not configured".to_string(),
        ))
    }

    fn download_genome(
        &self,
        _accession: &kira_biodata_manager::domain::GenomeAccession,
        _include: &[String],
        _destination: &std::path::Path,
    ) -> Result<kira_biodata_manager::ncbi::DownloadInfo, KiraError> {
        Err(KiraError::NcbiHttp(
            "NCBI client not configured".to_string(),
        ))
    }
}

impl RcsbClient for NopRcsb {
    fn download_structure(
        &self,
        _id: &kira_biodata_manager::domain::ProteinId,
        _format: kira_biodata_manager::domain::ProteinFormat,
        _destination: &std::path::Path,
    ) -> Result<(), KiraError> {
        Err(KiraError::RcsbHttp(
            "RCSB client not configured".to_string(),
        ))
    }

    fn fetch_metadata(
        &self,
        _id: &kira_biodata_manager::domain::ProteinId,
    ) -> Result<kira_biodata_manager::rcsb::RcsbMetadata, KiraError> {
        Err(KiraError::RcsbHttp(
            "RCSB client not configured".to_string(),
        ))
    }
}

impl SrrClient for NopSrr {
    fn download_fastq(
        &self,
        _id: &kira_biodata_manager::domain::SrrId,
        _paired: bool,
        _destination_dir: &std::path::Path,
    ) -> Result<Vec<std::path::PathBuf>, KiraError> {
        Err(KiraError::MissingTool(
            "SRA tools not configured".to_string(),
        ))
    }

    fn tool_info(&self) -> kira_biodata_manager::srr::ToolInfo {
        kira_biodata_manager::srr::ToolInfo {
            datasets: None,
            sra_toolkit: None,
        }
    }
}

impl UniprotClient for NopUniprot {
    fn fetch(
        &self,
        _id: &kira_biodata_manager::domain::UniprotId,
    ) -> Result<kira_biodata_manager::uniprot::UniprotRecord, KiraError> {
        Err(KiraError::UniprotHttp(
            "UniProt client not configured".to_string(),
        ))
    }
}

impl GeoClient for NopGeo {
    fn fetch_soft_text(
        &self,
        _accession: &kira_biodata_manager::domain::GeoSeriesAccession,
    ) -> Result<String, KiraError> {
        Err(KiraError::GeoHttp("GEO client not configured".to_string()))
    }

    fn download_url(&self, _url: &str, _destination: &std::path::Path) -> Result<(), KiraError> {
        Err(KiraError::GeoHttp("GEO client not configured".to_string()))
    }
}

impl KnowledgeClient for NopKnowledge {
    fn download_go(&self, _destination: &std::path::Path) -> Result<Vec<u8>, KiraError> {
        Err(KiraError::KnowledgeHttp(
            "knowledge client not configured".to_string(),
        ))
    }

    fn download_kegg_pathways(&self, _destination: &std::path::Path) -> Result<(), KiraError> {
        Err(KiraError::KnowledgeHttp(
            "knowledge client not configured".to_string(),
        ))
    }

    fn download_kegg_pathway_links(&self, _destination: &std::path::Path) -> Result<(), KiraError> {
        Err(KiraError::KnowledgeHttp(
            "knowledge client not configured".to_string(),
        ))
    }

    fn download_reactome_pathways(&self, _destination: &std::path::Path) -> Result<(), KiraError> {
        Err(KiraError::KnowledgeHttp(
            "knowledge client not configured".to_string(),
        ))
    }

    fn download_reactome_mappings(&self, _destination: &std::path::Path) -> Result<(), KiraError> {
        Err(KiraError::KnowledgeHttp(
            "knowledge client not configured".to_string(),
        ))
    }
}

fn run_fetch<
    N: NcbiClient + 'static,
    R: RcsbClient + 'static,
    S: SrrClient + 'static,
    U: UniprotClient + 'static,
    G: GeoClient + 'static,
    K: KnowledgeClient + 'static,
>(
    args: FetchArgs,
    app: App<N, R, S, U, G, K>,
    output_mode: OutputMode,
) -> miette::Result<()> {
    let FetchArgs {
        specifier,
        config,
        format,
        paired,
        force,
        no_cache,
        dry_run,
    } = args;

    let specifier = specifier
        .map(|value| value.parse::<DatasetSpecifier>())
        .transpose()
        .into_diagnostic()?;

    let resolved_config = if specifier.is_none() {
        ConfigLoader::resolve(config.as_deref())
            .into_diagnostic()
            .map(Some)?
    } else {
        None
    };

    if requires_srr_tools(specifier.as_ref(), resolved_config.as_ref()) {
        let status = SystemSrrClient::new().tool_status();
        if let SrrToolStatus::Missing { message } = status {
            return Err(miette::Report::msg(format!(
                "SRA tools not available: {message}\n\nInstall:\n  kira-bm tools install-sra\n\nAfter installing, add the SRA Toolkit directory to PATH and restart your terminal."
            )));
        }
    } else if let SrrToolStatus::Missing { .. } = SystemSrrClient::new().tool_status() {
        eprintln!(
            "warning: SRR identifiers require the external NCBI SRA Toolkit (sratools https://github.com/ncbi/sra-tools )."
        );
        eprintln!("warning: The toolkit is not bundled. Please install it separately if needed.");
    }

    let fetch_options = FetchOptions {
        force,
        no_cache,
        dry_run,
    };
    let overrides = build_overrides(specifier.as_ref(), format, paired)?;

    match output_mode {
        OutputMode::NonInteractive => {
            let result = app
                .fetch(
                    specifier,
                    resolved_config.as_ref(),
                    overrides.clone(),
                    fetch_options,
                    &JsonOutput,
                )
                .into_diagnostic()?;
            JsonOutput::print_fetch(&result).into_diagnostic()?;
            Ok(())
        }
        OutputMode::Interactive => {
            let mut tui = Tui::new(ProgressSinkKind::Fetch);
            if let SrrToolStatus::Missing { .. } = SystemSrrClient::new().tool_status() {
                tui.note_warning(
                    "warning: SRR identifiers require the external NCBI SRA Toolkit (sratools https://github.com/ncbi/sra-tools ).",
                );
                tui.note_warning(
                    "warning: The toolkit is not bundled. Please install it separately if needed.",
                );
            }
            let result = tui.run(move |sink| {
                app.fetch(
                    specifier,
                    resolved_config.as_ref(),
                    overrides,
                    fetch_options,
                    sink,
                )
            });
            match result {
                Ok(result) => {
                    tui.finish_fetch(&result)?;
                    Ok(())
                }
                Err(err) => {
                    let mut tui = Tui::new(ProgressSinkKind::Fetch);
                    tui.note_error(&format!("error: {err}"));
                    tui.idle_command().ok();
                    Ok(())
                }
            }
        }
    }
}

fn requires_srr_tools(
    specifier: Option<&DatasetSpecifier>,
    config: Option<&kira_biodata_manager::config::ResolvedConfig>,
) -> bool {
    if let Some(DatasetSpecifier::Srr(_)) = specifier {
        return true;
    }
    if let Some(config) = config {
        return !config.srr.is_empty();
    }
    false
}

fn run_tools(args: ToolsArgs) -> miette::Result<()> {
    match args.command {
        ToolsCommand::InstallSra => {
            println!(
                "Optional external dependency required for the optional `srr:<SRR_ID>` dataset feature.\n\n\
Install (official NCBI releases):\n  https://github.com/ncbi/sra-tools/wiki/02.-Installing-SRA-Toolkit\n\n\
After installation, add the SRA Toolkit `bin` directory to PATH\n\
and restart your terminal.\n\n\
If the user uses `srr:` datasets, the following external utilities are required:\n\
  - prefetch\n- fasterq-dump\n"
            );
            Ok(())
        }
    }
}

fn run_tools_from_line(line: &str) -> miette::Result<()> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    if parts.len() >= 2 && parts[0] == "tools" && parts[1] == "install-sra" {
        return run_tools(ToolsArgs {
            command: ToolsCommand::InstallSra,
        });
    }
    Err(miette::Report::msg("unknown tools command"))
}

fn build_overrides(
    specifier: Option<&DatasetSpecifier>,
    format: Option<FetchFormat>,
    paired: bool,
) -> Result<FetchOverrides, KiraError> {
    let mut overrides = FetchOverrides::default();
    if paired {
        if matches!(specifier, Some(DatasetSpecifier::Srr(_)) | None) {
            overrides.srr_paired = Some(true);
        } else {
            return Err(KiraError::InvalidFormat(
                "--paired is only valid for srr datasets".to_string(),
            ));
        }
    }
    let Some(format) = format else {
        return Ok(overrides);
    };
    match specifier {
        Some(DatasetSpecifier::Protein(_)) => {
            overrides.protein_format = Some(match format {
                FetchFormat::Cif => ProteinFormat::Cif,
                FetchFormat::Pdb => ProteinFormat::Pdb,
                FetchFormat::Bcif => ProteinFormat::Bcif,
                _ => {
                    return Err(KiraError::InvalidFormat(
                        "format must be cif|pdb|bcif for protein datasets".to_string(),
                    ));
                }
            });
        }
        Some(DatasetSpecifier::Srr(_)) => {
            overrides.srr_format = Some(match format {
                FetchFormat::Fastq => SrrFormat::Fastq,
                FetchFormat::Fasta => SrrFormat::Fasta,
                _ => {
                    return Err(KiraError::InvalidFormat(
                        "format must be fastq|fasta for srr datasets".to_string(),
                    ));
                }
            });
        }
        Some(DatasetSpecifier::Uniprot(_)) => {
            return Err(KiraError::InvalidFormat(
                "format override is not supported for uniprot datasets".to_string(),
            ));
        }
        Some(DatasetSpecifier::Doi(_)) => {
            return Err(KiraError::InvalidFormat(
                "format override is not supported for doi datasets".to_string(),
            ));
        }
        Some(DatasetSpecifier::Expression(_)) => {
            return Err(KiraError::InvalidFormat(
                "format override is not supported for expression datasets".to_string(),
            ));
        }
        Some(DatasetSpecifier::Expression10x(_)) => {
            return Err(KiraError::InvalidFormat(
                "format override is not supported for expression10x datasets".to_string(),
            ));
        }
        Some(DatasetSpecifier::Go) => {
            return Err(KiraError::InvalidFormat(
                "format override is not supported for go datasets".to_string(),
            ));
        }
        Some(DatasetSpecifier::Kegg) => {
            return Err(KiraError::InvalidFormat(
                "format override is not supported for kegg datasets".to_string(),
            ));
        }
        Some(
            DatasetSpecifier::Reactome
            | DatasetSpecifier::Genome(_)
            | DatasetSpecifier::Alphafold(_)
            | DatasetSpecifier::Ensembl(_)
            | DatasetSpecifier::Pfam(_),
        ) => {
            return Err(KiraError::InvalidFormat(
                "format override is not supported for this dataset type".to_string(),
            ));
        }
        None => match format {
            FetchFormat::Cif => overrides.protein_format = Some(ProteinFormat::Cif),
            FetchFormat::Pdb => overrides.protein_format = Some(ProteinFormat::Pdb),
            FetchFormat::Bcif => overrides.protein_format = Some(ProteinFormat::Bcif),
            FetchFormat::Fastq => overrides.srr_format = Some(SrrFormat::Fastq),
            FetchFormat::Fasta => overrides.srr_format = Some(SrrFormat::Fasta),
        },
    }

    Ok(overrides)
}

fn run_list<
    N: NcbiClient + 'static,
    R: RcsbClient + 'static,
    S: SrrClient + 'static,
    U: UniprotClient + 'static,
    G: GeoClient + 'static,
    K: KnowledgeClient + 'static,
>(
    app: App<N, R, S, U, G, K>,
    output_mode: OutputMode,
) -> miette::Result<()> {
    match output_mode {
        OutputMode::NonInteractive => {
            let result = app.list(&JsonOutput).into_diagnostic()?;
            JsonOutput::print_list(&result).into_diagnostic()?;
            Ok(())
        }
        OutputMode::Interactive => {
            let mut tui = Tui::new(ProgressSinkKind::List);
            let result = tui.run(move |sink| app.list(sink))?;
            tui.finish_list(&result)?;
            Ok(())
        }
    }
}

fn run_info<
    N: NcbiClient + 'static,
    R: RcsbClient + 'static,
    S: SrrClient + 'static,
    U: UniprotClient + 'static,
    G: GeoClient + 'static,
    K: KnowledgeClient + 'static,
>(
    args: InfoArgs,
    app: App<N, R, S, U, G, K>,
    output_mode: OutputMode,
) -> miette::Result<()> {
    let specifier = args
        .specifier
        .parse::<DatasetSpecifier>()
        .into_diagnostic()?;

    match output_mode {
        OutputMode::NonInteractive => {
            let result = app.info(specifier, &JsonOutput).into_diagnostic()?;
            JsonOutput::print_info(&result).into_diagnostic()?;
            Ok(())
        }
        OutputMode::Interactive => {
            let mut tui = Tui::new(ProgressSinkKind::Info);
            let result = tui.run(move |sink| app.info(specifier, sink))?;
            tui.finish_info(&result)?;
            Ok(())
        }
    }
}

fn run_clear<
    N: NcbiClient + 'static,
    R: RcsbClient + 'static,
    S: SrrClient + 'static,
    U: UniprotClient + 'static,
    G: GeoClient + 'static,
    K: KnowledgeClient + 'static,
>(
    app: App<N, R, S, U, G, K>,
    output_mode: OutputMode,
) -> miette::Result<()> {
    match output_mode {
        OutputMode::NonInteractive => {
            let result = app.clear(&JsonOutput).into_diagnostic()?;
            JsonOutput::print_clear(&result).into_diagnostic()?;
            Ok(())
        }
        OutputMode::Interactive => {
            let mut tui = Tui::new(ProgressSinkKind::Clear);
            let confirmed = tui.confirm_clear()?;
            if !confirmed {
                return Ok(());
            }
            let _result = tui.run(move |sink| app.clear(sink))?;
            tui.finish_clear()?;
            Ok(())
        }
    }
}

fn run_init<
    N: NcbiClient + 'static,
    R: RcsbClient + 'static,
    S: SrrClient + 'static,
    U: UniprotClient + 'static,
    G: GeoClient + 'static,
    K: KnowledgeClient + 'static,
>(
    app: App<N, R, S, U, G, K>,
    output_mode: OutputMode,
) -> miette::Result<()> {
    match output_mode {
        OutputMode::NonInteractive => {
            let result = app.init_config(&JsonOutput).into_diagnostic()?;
            JsonOutput::print_init(&result).into_diagnostic()?;
            Ok(())
        }
        OutputMode::Interactive => {
            let mut tui = Tui::new(ProgressSinkKind::Fetch);
            let _result = tui.run(move |sink| app.init_config(sink))?;
            Ok(())
        }
    }
}

fn run_verify(store: Store) -> miette::Result<()> {
    let report = kira_biodata_manager::verify::verify_project(&store).into_diagnostic()?;
    let json = serde_json::to_string_pretty(&report).into_diagnostic()?;
    println!("{json}");
    if report.mismatched > 0 || report.missing > 0 {
        return Err(miette::Report::msg(format!(
            "verify failed: {} mismatched, {} missing",
            report.mismatched, report.missing
        )));
    }
    Ok(())
}

fn run_doctor(store: Store) -> miette::Result<()> {
    let report = kira_biodata_manager::doctor::run_doctor(&store).into_diagnostic()?;
    let json = serde_json::to_string_pretty(&report).into_diagnostic()?;
    println!("{json}");
    if !report.ok {
        return Err(miette::Report::msg("doctor: one or more checks failed"));
    }
    Ok(())
}

fn run_reindex(store: Store) -> miette::Result<()> {
    let mut index = kira_biodata_manager::index::Index::open(&store).into_diagnostic()?;
    let report = index.rebuild(&store).into_diagnostic()?;
    let json = serde_json::to_string_pretty(&report).into_diagnostic()?;
    println!("{json}");
    Ok(())
}

fn run_search(store: Store, args: SearchArgs) -> miette::Result<()> {
    let index = kira_biodata_manager::index::Index::open(&store).into_diagnostic()?;
    let hits = index.search(&args.query, args.limit).into_diagnostic()?;
    let json = serde_json::to_string_pretty(&hits).into_diagnostic()?;
    println!("{json}");
    Ok(())
}

fn run_xref(store: Store, args: XrefArgs) -> miette::Result<()> {
    let spec = args
        .specifier
        .parse::<DatasetSpecifier>()
        .into_diagnostic()?;
    let dataset_type = spec.dataset_type();
    let id = match &spec {
        DatasetSpecifier::Protein(id) => id.as_str().to_string(),
        DatasetSpecifier::Genome(acc) => acc.as_str().to_string(),
        DatasetSpecifier::Srr(id) => id.as_str().to_string(),
        DatasetSpecifier::Uniprot(id) => id.as_str().to_string(),
        DatasetSpecifier::Doi(id) => id.as_str().to_string(),
        DatasetSpecifier::Expression(id) | DatasetSpecifier::Expression10x(id) => {
            id.as_str().to_string()
        }
        DatasetSpecifier::Alphafold(id) => id.as_str().to_string(),
        DatasetSpecifier::Ensembl(spec) => spec.as_canonical(),
        DatasetSpecifier::Pfam(id) => id.as_str().to_string(),
        DatasetSpecifier::Go => "go".to_string(),
        DatasetSpecifier::Kegg => "kegg".to_string(),
        DatasetSpecifier::Reactome => "reactome".to_string(),
    };
    let index = kira_biodata_manager::index::Index::open(&store).into_diagnostic()?;
    let refs = index.xrefs(dataset_type, &id).into_diagnostic()?;
    let json = serde_json::to_string_pretty(&refs).into_diagnostic()?;
    println!("{json}");
    Ok(())
}

fn run_tree(store: Store, args: TreeArgs) -> miette::Result<()> {
    let index = kira_biodata_manager::index::Index::open(&store).into_diagnostic()?;
    let node = index.doi_tree(&args.doi).into_diagnostic()?;
    let json = serde_json::to_string_pretty(&node).into_diagnostic()?;
    println!("{json}");
    Ok(())
}

fn run_stats(args: StatsArgs) -> miette::Result<()> {
    let stats =
        kira_biodata_manager::bio::stats(std::path::Path::new(&args.path)).into_diagnostic()?;
    let json = serde_json::to_string_pretty(&stats).into_diagnostic()?;
    println!("{json}");
    Ok(())
}

fn run_region(args: RegionArgs) -> miette::Result<()> {
    let bytes = kira_biodata_manager::bio::extract_region(
        std::path::Path::new(&args.input),
        &args.region,
        std::path::Path::new(&args.output),
    )
    .into_diagnostic()?;
    println!("{{\"bytes\": {bytes}}}");
    Ok(())
}

fn run_convert(args: ConvertArgs) -> miette::Result<()> {
    let count = match (args.from, args.to) {
        (ConvertFormat::Cif, ConvertFormat::Pdb) => kira_biodata_manager::bio::cif_to_pdb(
            std::path::Path::new(&args.input),
            std::path::Path::new(&args.output),
        )
        .into_diagnostic()?,
        (ConvertFormat::Pdb, ConvertFormat::Cif) => kira_biodata_manager::bio::pdb_to_cif(
            std::path::Path::new(&args.input),
            std::path::Path::new(&args.output),
        )
        .into_diagnostic()?,
        (a, b) if std::mem::discriminant(&a) == std::mem::discriminant(&b) => {
            return Err(miette::Report::msg("from and to must differ"));
        }
        _ => return Err(miette::Report::msg("unsupported conversion")),
    };
    println!("{{\"atoms\": {count}}}");
    Ok(())
}

fn run_export(store: Store, args: ExportArgs) -> miette::Result<()> {
    let output = std::path::PathBuf::from(&args.output);
    let artifact = match args.target {
        ExportTarget::Snakemake => kira_biodata_manager::exports::export_snakemake(&store, &output),
        ExportTarget::Bibtex => {
            kira_biodata_manager::exports::export_citations_bibtex(&store, &output)
        }
        ExportTarget::Ris => kira_biodata_manager::exports::export_citations_ris(&store, &output),
        ExportTarget::Dockerfile => {
            kira_biodata_manager::exports::export_dockerfile(&store, &output)
        }
    }
    .into_diagnostic()?;
    let json = serde_json::to_string_pretty(&artifact).into_diagnostic()?;
    println!("{json}");
    Ok(())
}

fn run_prune(store: Store) -> miette::Result<()> {
    let config = ConfigLoader::resolve(None).into_diagnostic()?;
    let report = kira_biodata_manager::ops::prune_project(&store, &config).into_diagnostic()?;
    let json = serde_json::to_string_pretty(&report).into_diagnostic()?;
    println!("{json}");
    Ok(())
}

fn run_gc(store: Store, args: GcArgs) -> miette::Result<()> {
    let bytes = (args.max_size_gb * 1024.0 * 1024.0 * 1024.0) as u64;
    let report = kira_biodata_manager::ops::gc_cache(&store, bytes).into_diagnostic()?;
    let json = serde_json::to_string_pretty(&report).into_diagnostic()?;
    println!("{json}");
    Ok(())
}

fn run_settings(args: SettingsArgs) -> miette::Result<()> {
    use kira_biodata_manager::settings::Settings;
    let mut settings = Settings::load().into_diagnostic()?;
    match args.action {
        SettingsAction::Show => {
            let json = serde_json::to_string_pretty(&settings).into_diagnostic()?;
            println!("{json}");
        }
        SettingsAction::AddMirror { from, to } => {
            settings.mirrors.insert(from, to);
            settings.save().into_diagnostic()?;
            println!("{{\"ok\": true}}");
        }
        SettingsAction::RemoveMirror { from } => {
            settings.mirrors.remove(&from);
            settings.save().into_diagnostic()?;
            println!("{{\"ok\": true}}");
        }
        SettingsAction::SetCredential { key, value } => {
            settings.credentials.insert(key, value);
            settings.save().into_diagnostic()?;
            println!("{{\"ok\": true}}");
        }
    }
    Ok(())
}
