# Data Formats

## kira-bm.lock

The supported on-disk schema version is 1.

```json
{
  "schema_version": 1,
  "generator": "kira-bm/0.2.0",
  "entries": {
    "protein:1LYZ:cif": {
      "dataset_type": "protein",
      "id": "1LYZ",
      "source": "rcsb",
      "format": "cif",
      "release": "1977-04-12T00:00:00.000+00:00",
      "kind": "file",
      "algorithm": "sha256",
      "digest": "…",
      "resolved_path": ".kira-bm/proteins/1LYZ/1LYZ.cif",
      "size_bytes": 123,
      "recorded_at": "2026-01-01T00:00:00Z",
      "options": { "release": "…" }
    }
  }
}
```

- Keys are `type:id` or `type:id:format` for variants (protein, SRR and NCBI genome packages).
  Genome formats are `include-<sha256>`, derived from the normalized `include` list.
- `resolved_path` is relative to the project directory (the one containing `.kira-bm/`), with `/` separators.
- `release` is the upstream version when the provider exposes one.
- `source_urls` records the registry locations for newly downloaded artifacts.
- Directory digests exclude kira-bm's own `metadata.json` files and `.kira-*` markers.

## metadata/<type>/<id>[.<format>].json

```json
{
  "source": "ncbi",
  "dataset_type": "genome",
  "id": "GCF_000005845.2",
  "format": null,
  "downloaded_at": "…",
  "tool": "kira-bm/0.2.0",
  "resolved_path": "genomes/GCF_000005845.2.include-<sha256>",
  "options": { "include": ["genome", "gff3", "protein", "seq-report"], "md5_verified_files": 6, "release": "2" }
}
```

`resolved_path` is relative to the store root that contains the record. `options` holds request
options that are part of the dataset identity (a cached copy is reused only when they match) plus
facts recorded at download time.

## doi_resolution.json

Generated during `doi:<DOI>` resolution. Stored at:

```
.kira-bm/doi/<ENCODED_DOI>/doi_resolution.json
```

### Fields

- `doi` — the resolved DOI (lowercased).
- `source` — Crossref metadata fields used for extraction.
  - `title`
  - `abstract_text`
  - `references`
  - `links`
  - `data_availability`
- `extracted` — identifiers extracted via regex.
- `validation` — per-identifier validation status.
- `hydrated` — expansions from GEO/BioProject/ENA hierarchies.
- `resolved_targets` — final dataset targets to download.
- `unresolved` — identifiers that could not be validated or hydrated.

## srr metadata.json

```
.kira-bm/srr/<RUN>.<format>/metadata.json
```

- `registry` — `ena` or `sra-toolkit` (where the reads came from).
- `format` — `fastq` or `fasta`.
- `paired` — detected layout.
- `files` — `reads.fastq.gz` or `reads_1.fastq.gz`, `reads_2.fastq.gz`[, `reads_unpaired.fastq.gz`] (`.fasta.gz` for fasta).
- `tools` — SRA Toolkit version when it was used.
- `conversion` — `fastq_to_fasta` for fasta output.

## expression metadata.json

Generated during `expression:<GSE>` or `expression10x:<GSE>`. Stored at:

```
.kira-bm/expression/<GSE>/metadata/metadata.json
.kira-bm/expression10x/<GSE>/metadata/metadata.json
```

### Fields

- `registry` — `geo`.
- `type` — `expression` or `expression10x`.
- `accession` — GEO series accession.
- `organism` — series organism if available.
- `bundle_format` — `10x` for expression10x.
- `n_bundles` — number of detected 10x bundles.
- `samples_included` — whether per-sample supplementary files were downloaded.
- `files` — filenames included in the dataset.
- `downloaded_at` — ISO-8601 timestamp.

## alphafold metadata.json

- `accession`, `version` (AlphaFold DB model version), `models` (one entry per fragment with
  sequence range, mean pLDDT and source URLs), `files`.

## ensembl metadata.json

- `species`, `release`, `assembly` (coordinate system, e.g. `GRCh38`), `assembly_name` (`GRCh38.p14`),
  `assembly_accession`, `fasta_variant` (`primary_assembly` or `toplevel`), `files`.

## knowledge metadata.json

Generated for `go`, `kegg`, `reactome`. Stored at:

```
.kira-bm/knowledge/go/metadata.json          (or knowledge/go@YYYY-MM-DD/)
.kira-bm/knowledge/kegg/metadata.json
.kira-bm/knowledge/reactome/metadata.json
```

### Fields

- `registry` — `go` / `kegg` / `reactome`.
- `type` — dataset name.
- `version` — release identifier (GO `data-version`, KEGG release from `/info/kegg`, Reactome database version).
- `release_date` — release date if available.
- `source_urls` — official source endpoints.
- `license` — licence note when the source restricts use (KEGG: academic use only).
- `downloaded_at` — ISO-8601 timestamp.

## kira-bm.manifest.json (export)

```json
{
  "generator": "kira-bm/0.2.0",
  "project_dir": ".",
  "datasets": [
    { "key": "srr:DRR051805:fastq", "dataset_type": "srr", "id": "DRR051805", "format": "fastq",
      "source": "sra", "path": ".kira-bm/srr/DRR051805", "kind": "directory", "downloaded_at": "…" }
  ]
}
```
