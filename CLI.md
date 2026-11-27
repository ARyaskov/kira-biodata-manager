# KIRA-BM CLI Reference

All commands are for the `kira-bm` binary.

## Global options

- `--non-interactive` — disables TUI, outputs JSON for list/info and JSON summary for fetch/clear/init
- `-h, --help`
- `-V, --version`

## Exit codes

- `0` success
- `1` usage or local error (invalid specifier, filesystem, unrepresentable conversion)
- `2` nothing to do / not found (missing config, dataset not found, DOI without identifiers)
- `3` remote service or external tool failure, including a batch where some datasets failed

## fetch

```
kira-bm fetch [SPECIFIER] [--config PATH] [--format <fmt>] [--paired] [--samples] [--force] [--no-cache] [--dry-run] [--locked] [--offline] [--non-interactive]
```

Notes:
- If `SPECIFIER` is omitted, the tool loads `kira-bm.json` from the current directory and fetches every
  dataset; failures do not stop the batch (each failed item is reported with `action: "error"`).
- If `--config PATH` is set, only that file is used.
- `--format` is only valid for `protein` (`cif|pdb|bcif`) and `srr` (`fastq|fasta`) datasets.
- `--paired` asserts a paired-end `srr` run (the layout is detected automatically anyway).
- `--samples` makes `expression` download per-sample supplementary files in addition to series-level ones.
- `--no-cache` writes only to the project store.
- `--force` re-downloads even if cache/project already has the dataset.
- `--locked` requires a matching `kira-bm.lock` entry and checks the SHA-256 before placement.
  Without a specifier or an explicit `--config`, it restores every lockfile entry with its recorded options.
- `--offline` uses the project store and cache without fetching from a registry. Combine it with `--locked` to restore the same bytes from a populated cache.
- `--dry-run` reports what would happen without touching the stores.

### Supported specifiers

- `protein:<PDB_ID>` — e.g. `protein:1LYZ`, `protein:pdb_00001lyz`
  - formats: `cif` (default), `pdb`, `bcif`
- `genome:<ASSEMBLY>` — e.g. `genome:GCF_000005845.2`
- `srr:<RUN>` — e.g. `srr:SRR014966`, `srr:ERR123456`, `srr:DRR051805`
  - formats: `fastq` (default), `fasta`; output is always `.gz`
- `uniprot:<ACCESSION>` — e.g. `uniprot:P69905`, `uniprot:P04637-2`
- `alphafold:<ACCESSION>` — e.g. `alphafold:P69905`
- `ensembl:<species>@<release>` — e.g. `ensembl:homo_sapiens@113`
- `pfam:<PFxxxxx>` — e.g. `pfam:PF00001`
- `doi:<DOI>` — e.g. `doi:10.1038/s41586-020-2649-2`
- `expression:<GSE>` — e.g. `expression:GSE102902`
- `expression10x:<GSE>` — e.g. `expression10x:GSE128033`
- `go`, `go@YYYY-MM-DD`, `kegg`, `reactome`

### Examples

```
kira-bm fetch protein:1LYZ
kira-bm fetch protein:1LYZ --format bcif
kira-bm fetch genome:GCF_000005845.2
kira-bm fetch srr:SRR014966 --format fastq --paired
kira-bm fetch uniprot:P69905
kira-bm fetch alphafold:P69905
kira-bm fetch ensembl:homo_sapiens@113
kira-bm fetch doi:10.1038/s41586-020-2649-2
kira-bm fetch expression:GSE102902 --samples
kira-bm fetch expression10x:GSE128033
kira-bm fetch go@2024-01-17
```

## add

Alias of `fetch`.

## list

```
kira-bm list [--non-interactive]
```

Lists datasets available in the project store and global cache (sorted by type, id, format).

## info

```
kira-bm info <SPECIFIER> [--non-interactive]
```

Prints metadata, request options and resolved paths for a dataset.

## verify

```
kira-bm verify
```

Recomputes digests for every `kira-bm.lock` entry (paths relative to the project directory)
and fails with exit code 1 when anything is missing or mismatched.

## clear

```
kira-bm clear [--non-interactive]
```

Clears only the project-local store (`./.kira-bm/`).

## init

```
kira-bm init [--non-interactive]
```

Generates `kira-bm.json` from datasets already present in the project store (all dataset types,
including genome `include` lists and knowledge bases).

## prune

```
kira-bm prune
```

Removes project datasets that are neither listed in `kira-bm.json` nor resolved from one of its DOIs.

## gc

```
kira-bm gc --max-size-gb <N>
```

Shrinks the global cache to the limit, least recently *used* datasets first (a cache hit counts as
use), and removes orphaned cache metadata records.

## export

The \`manifest\` target includes a schema version and paths and roles for individual files.
The \`nf-core-rnaseq\` target takes \`--samples PATH\` with a JSON mapping such as
\`{"SRR123":{"sample":"sample_a","strandedness":"auto"}}\`. Use the same sample
name for multiple runs of one biological sample and keep pairing and strandedness consistent.
The CSV uses absolute FASTQ paths. Runs with orphan reads require a workflow that
can handle the additional file listed in the manifest.
Use the 10x target with --accession GSE and a new output directory to prepare
one canonical matrix directory per sample for Seurat or Scanpy.



```
kira-bm export --target manifest|snakemake|nextflow|nf-core-rnaseq|10x|bibtex|ris|dockerfile --output PATH [--samples PATH] [--accession GSE]
```

- `manifest`: JSON list of datasets with project-relative paths.
- `snakemake`: `KIRA_DATASETS` dict + `kira_dataset(key)` helper, directories wrapped in `directory()`.
- `nextflow`: samplesheet CSV (`sample,dataset_type,source,format,path,fastq_1,fastq_2`).

## stats / region / convert

```
kira-bm stats <FASTA|FASTQ[.gz]>
kira-bm region <FASTA[.gz]> <CHR:START-END> <OUTPUT.fa>
kira-bm convert --from cif --to pdb <IN> <OUT>
```

- `stats` streams the file (constant memory), recognises `.fa .fasta .fna .faa .ffn .frn .fas .fsa` and
  `.fq .fastq`, and reports Q20/Q30 for FASTQ.
- `region` uses a samtools `.fai` index for plain FASTA and `.fai` plus `.gzi` for BGZF-compressed FASTA.
- `convert` handles MODEL/ENDMDL, altLoc, insertion codes and charges; entries that cannot be represented
  in the fixed-width PDB format (multi-character chains, long residue names, >99 999 atoms) are rejected
  instead of being truncated.

## reindex / search / xref / tree

Local SQLite index over project metadata (`kira-bm reindex` first).

## doctor

Connectivity, disk space, SRA Toolkit and hard-link checks.

## settings

```
kira-bm settings show
kira-bm settings add-mirror https://ftp.ncbi.nlm.nih.gov/ https://mirror.example.org/ncbi/
kira-bm settings remove-mirror https://ftp.ncbi.nlm.nih.gov/
```

Mirrors are applied to every download.

## tools install-sra

Prints official SRA Toolkit install instructions (only needed for runs ENA does not mirror).

## bundle

```bash
kira-bm bundle export study-data [--key protein:1LYZ:cif]
kira-bm bundle import study-data
```

An export contains a v1 `kira-bm.lock` and the locked files under `artifacts/`.
Repeat `--key` to select exact lock keys. With no keys, the bundle contains
all entries. Import verifies the files before installing them in the cache
and rejects a conflicting cached artifact.

Copy `study-data/kira-bm.lock` into the destination project and run
`kira-bm fetch --locked --offline` to restore the project from that cache.
