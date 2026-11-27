# KIRA-BM Pipelines

This document describes the internal data flow for major operations in kira-bm.

## Common placement flow (every dataset type)

1. Lock the project for the entire fetch before cleaning its staging directories.
   Fetches using the shared cache hold a shared cache guard and an exclusive per-dataset lock.
   Garbage collection takes the exclusive cache guard.
2. Project hit: the target exists and its metadata options match the request -> `project`.
3. Cache hit: the cached copy exists and its options match -> hard-link (or copy) into the project,
   write project metadata, touch the cache "last used" marker -> `cache`.
4. Otherwise download into a staging directory inside `.kira-bm/`, move it atomically into place,
   write metadata, then link into the cache (unless `--no-cache`) -> `download`.
5. Before publishing an artifact, write a recovery record containing its SHA-256 and metadata.
   Publish the files and metadata, then save the accumulated lockfile entries once per batch
   before removing the recovery records. The next fetch reconciles interrupted publications.
   Unchanged datasets keep their existing lock entry without re-hashing during ordinary fetches.

Every download goes through one layer: mirrors from settings, retries with backoff and
`Retry-After`, HTTP range resume, `Content-Length`/`Content-Range` and optional MD5 verification.

Locked fetch checks candidate data against the project's existing lockfile before placement.
With offline mode enabled, a missing or mismatching local copy fails without contacting a registry.

## SRR / ERR / DRR runs

**Input:** `srr:<RUN>` (`--format fastq|fasta`, `--paired`)

New runs are stored as `srr/<RUN>.<format>/`. Existing single-format directories
are still recognised.

**Steps:**
1. Ask the ENA portal `filereport` for `fastq_ftp`, `fastq_md5`, `fastq_bytes`.
2. If ENA mirrors the run: download every FASTQ (already gzip-compressed) with MD5 + size verification.
3. Otherwise: `prefetch` + `fasterq-dump --split-3` (SRA Toolkit) into staging.
4. Classify files by the `_1`/`_2` suffix convention (mates, optional unpaired file, or single-end).
   The orphan file produced by `--split-3` is never mistaken for mate 1.
5. Normalise names to `reads[_1|_2|_unpaired].fastq.gz`, gzip-compressing plain FASTQ; `--format fasta`
   converts to `.fasta.gz`.

## DOI resolution and dataset hydration

**Input:** `doi:<DOI>`

**Outputs:**
- `doi_resolution.json` written to the project store.
- Downloaded datasets for resolved targets (if any).

**Steps:**
1. Resolve DOI metadata via Crossref REST API.
2. Extract public repository identifiers using strict regex matching (PDB candidates must be labelled
   or upper-case; unit-like tokens are ignored).
3. Validate identifiers via public APIs (NCBI, RCSB, UniProt, ENA). E-utilities calls are POSTed in
   batches with `tool`, `email` (`NCBI_EMAIL`) and `api_key` (`NCBI_API_KEY`); service errors are
   surfaced, never reported as "not found".
4. Hydrate hierarchies (GSE -> SRR via batched `gds -> sra` E-link, per-GSM walk only as fallback;
   BioProject -> SRR / assemblies; ENA project -> runs).
5. Resolve final dataset targets and dispatch to existing providers; per-target failures are recorded
   as `error` items without aborting the batch.

**Guarantees:**
- Deterministic extraction using explicit regex patterns only.
- No PDF parsing, HTML scraping, or probabilistic inference.
- Provenance captured in `doi_resolution.json`; `prune` keeps datasets hydrated from a listed DOI.

## GEO expression download (expression / expression10x)

**Input:** `expression:<GSE>` or `expression10x:<GSE>`

**Outputs:**
- GEO SOFT text captured in `.kira-bm/<type>/<GSE>/metadata/geo_soft.txt`.
- `metadata.json` with organism/bundle summary.
- Downloaded supplementary files (preserved, no recompression).

**Steps:**
1. Stream the family SOFT record to disk (it can be hundreds of MB) and parse it line by line.
2. `expression`: series-level `!Series_supplementary_file` URLs; per-sample files are added with
   `--samples` (or when the series has no series-level files).
3. `expression10x`: group files by their common prefix and keep every complete triplet
   `*matrix.mtx(.gz)` + `*barcodes.tsv(.gz)` + `*features|genes.tsv(.gz)` (GEO names are
   `GSM…_<sample>_matrix.mtx.gz`).
4. Download with at most `KIRA_BM_DOWNLOAD_JOBS` (default 4) parallel connections into the staging
   directory, then rename into place.

**Failure modes:**
- If no supplementary files exist, an explicit GEO error is returned.
- If `expression10x` has no complete bundle, the command fails with a clear message.

## Knowledge base fetch (GO / KEGG / Reactome)

**Input:** `go`, `go@YYYY-MM-DD`, `kegg`, `reactome`

**Outputs:**
- Official release files in `.kira-bm/knowledge/<name>/` (and the cache).
- `metadata.json` with source URLs, release (GO `data-version`, KEGG `/info/kegg` release,
  Reactome database version) and licence note.
- A `kira-bm.lock` entry like any other dataset.

**Steps:**
1. Download official release artifacts (OBO/flat files); pinned GO releases come from
   `release.geneontology.org/<date>/`.
2. Place in project and cache through the common flow.

## Cache garbage collection

`kira-bm gc --max-size-gb N` removes datasets least recently used first; "used" is the
`.kira-last-used` marker touched by every cache hit or fill (directory mtime as fallback).
Orphaned `metadata/<type>/<id>.json` records are deleted afterwards.
