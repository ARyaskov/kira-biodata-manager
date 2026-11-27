use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use flate2::read::MultiGzDecoder;
use serde::Serialize;

use crate::error::KiraError;

const IO_BUF: usize = 256 * 1024;

#[derive(Debug, Clone, Default, Serialize)]
pub struct SequenceStats {
    pub format: String,
    pub records: u64,
    pub total_bases: u64,
    pub min_length: u64,
    pub max_length: u64,
    pub mean_length: f64,
    pub n50: u64,
    pub gc_percent: f64,
    /// Fraction of `N` (any case) among bases.
    pub n_percent: f64,
    /// FASTQ only (Phred+33): fraction of bases with quality >= 20 / >= 30.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub q20_percent: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub q30_percent: Option<f64>,
}

/// Recognised sequence formats by file name (compression suffixes stripped).
pub fn detect_format(path: &Path) -> Result<String, KiraError> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    let stripped = name
        .trim_end_matches(".gz")
        .trim_end_matches(".bgz")
        .trim_end_matches(".bgzf")
        .to_string();
    const FASTA: &[&str] = &[
        ".fa", ".fasta", ".fna", ".faa", ".ffn", ".frn", ".fas", ".fsa", ".mpfa", ".pep", ".seq",
    ];
    const FASTQ: &[&str] = &[".fq", ".fastq"];
    if FASTA.iter().any(|ext| stripped.ends_with(ext)) {
        Ok("fasta".to_string())
    } else if FASTQ.iter().any(|ext| stripped.ends_with(ext)) {
        Ok("fastq".to_string())
    } else {
        Err(KiraError::SrrConversion(format!(
            "cannot detect sequence format from filename: {}",
            path.display()
        )))
    }
}

fn is_gz(path: &Path) -> bool {
    path.extension().and_then(|e| e.to_str()).is_some_and(|e| {
        ["gz", "bgz", "bgzf"]
            .iter()
            .any(|suffix| e.eq_ignore_ascii_case(suffix))
    })
}

/// Opens plain or gzip/bgzip-compressed text.
pub fn open_text_reader(path: &Path) -> Result<Box<dyn BufRead>, KiraError> {
    let file = File::open(path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    if is_gz(path) {
        Ok(Box::new(BufReader::with_capacity(
            IO_BUF,
            MultiGzDecoder::new(file),
        )))
    } else {
        Ok(Box::new(BufReader::with_capacity(IO_BUF, file)))
    }
}

pub fn stats(path: &Path) -> Result<SequenceStats, KiraError> {
    let format = detect_format(path)?;
    let reader = open_text_reader(path)?;
    match format.as_str() {
        "fasta" => stats_fasta(reader, format),
        "fastq" => stats_fastq(reader, format),
        other => Err(KiraError::SrrConversion(format!(
            "unsupported sequence format: {other}"
        ))),
    }
}

/// Streaming accumulator; keeps a length histogram instead of one entry per
/// record so memory is bounded by the number of *distinct* lengths.
#[derive(Default)]
struct StatsAcc {
    records: u64,
    total_bases: u64,
    gc: u64,
    n: u64,
    lengths: BTreeMap<u64, u64>,
    qual_bases: u64,
    q20: u64,
    q30: u64,
}

impl StatsAcc {
    fn push_record(&mut self, len: u64) {
        self.records += 1;
        self.total_bases += len;
        *self.lengths.entry(len).or_insert(0) += 1;
    }

    fn count_bases(&mut self, seq: &[u8]) -> u64 {
        let mut len = 0u64;
        for &b in seq {
            if b.is_ascii_whitespace() {
                continue;
            }
            len += 1;
            match b {
                b'g' | b'G' | b'c' | b'C' | b'S' | b's' => self.gc += 1,
                b'n' | b'N' => self.n += 1,
                _ => {}
            }
        }
        len
    }

    fn count_quals(&mut self, qual: &[u8]) {
        for &q in qual {
            if q < b'!' {
                continue;
            }
            let phred = q - b'!';
            self.qual_bases += 1;
            if phred >= 20 {
                self.q20 += 1;
            }
            if phred >= 30 {
                self.q30 += 1;
            }
        }
    }

    fn finish(self, format: String) -> SequenceStats {
        if self.records == 0 {
            return SequenceStats {
                format,
                ..Default::default()
            };
        }
        let min_length = *self.lengths.keys().next().unwrap_or(&0);
        let max_length = *self.lengths.keys().next_back().unwrap_or(&0);
        let mean_length = self.total_bases as f64 / self.records as f64;
        let half = self.total_bases.div_ceil(2);
        let mut acc = 0u64;
        let mut n50 = 0u64;
        for (len, count) in self.lengths.iter().rev() {
            acc += len * count;
            if acc >= half {
                n50 = *len;
                break;
            }
        }
        let pct = |num: u64, den: u64| {
            if den > 0 {
                num as f64 / den as f64 * 100.0
            } else {
                0.0
            }
        };
        let (q20_percent, q30_percent) = if self.qual_bases > 0 {
            (
                Some(pct(self.q20, self.qual_bases)),
                Some(pct(self.q30, self.qual_bases)),
            )
        } else {
            (None, None)
        };
        SequenceStats {
            format,
            records: self.records,
            total_bases: self.total_bases,
            min_length,
            max_length,
            mean_length,
            n50,
            gc_percent: pct(self.gc, self.total_bases),
            n_percent: pct(self.n, self.total_bases),
            q20_percent,
            q30_percent,
        }
    }
}

fn trim_eol(buf: &mut Vec<u8>) {
    while buf.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
        buf.pop();
    }
}

fn stats_fasta(mut reader: Box<dyn BufRead>, format: String) -> Result<SequenceStats, KiraError> {
    let mut acc = StatsAcc::default();
    let mut line = Vec::new();
    let mut in_record = false;
    let mut current_len = 0u64;
    loop {
        line.clear();
        let n = reader
            .read_until(b'\n', &mut line)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if n == 0 {
            break;
        }
        if line.first() == Some(&b'>') {
            if in_record {
                acc.push_record(current_len);
            }
            in_record = true;
            current_len = 0;
            continue;
        }
        if in_record {
            current_len += acc.count_bases(&line);
        }
    }
    if in_record {
        acc.push_record(current_len);
    }
    Ok(acc.finish(format))
}

fn stats_fastq(mut reader: Box<dyn BufRead>, format: String) -> Result<SequenceStats, KiraError> {
    let mut acc = StatsAcc::default();
    let mut header = Vec::new();
    let mut seq = Vec::new();
    let mut plus = Vec::new();
    let mut qual = Vec::new();
    let mut read = |buf: &mut Vec<u8>| -> Result<usize, KiraError> {
        buf.clear();
        let n = reader
            .read_until(b'\n', buf)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        trim_eol(buf);
        Ok(n)
    };
    loop {
        if read(&mut header)? == 0 {
            break;
        }
        if header.is_empty() {
            continue;
        }
        if header.first() != Some(&b'@') {
            return Err(KiraError::SrrConversion(
                "invalid FASTQ: record does not start with '@'".to_string(),
            ));
        }
        if read(&mut seq)? == 0 || read(&mut plus)? == 0 || read(&mut qual)? == 0 {
            return Err(KiraError::SrrConversion(
                "invalid FASTQ: truncated record".to_string(),
            ));
        }
        if plus.first() != Some(&b'+') || seq.len() != qual.len() {
            return Err(KiraError::SrrConversion(
                "invalid FASTQ: expected '+' separator and one quality score per base".to_string(),
            ));
        }
        let len = acc.count_bases(&seq);
        acc.push_record(len);
        acc.count_quals(&qual);
    }
    Ok(acc.finish(format))
}

/// `CHR:START-END` (1-based, inclusive; digits may contain `,`).
pub fn parse_region(region: &str) -> Result<(String, u64, u64), KiraError> {
    let (target, rest) = region
        .rsplit_once(':')
        .ok_or_else(|| KiraError::SrrConversion("region must be CHR:START-END".to_string()))?;
    let (start, end) = rest
        .split_once('-')
        .ok_or_else(|| KiraError::SrrConversion("region must be CHR:START-END".to_string()))?;
    let parse = |v: &str, what: &str| -> Result<u64, KiraError> {
        v.replace([',', '_'], "")
            .trim()
            .parse::<u64>()
            .map_err(|_| KiraError::SrrConversion(format!("invalid region {what}")))
    };
    let start = parse(start, "start")?;
    let end = parse(end, "end")?;
    if start == 0 || end < start {
        return Err(KiraError::SrrConversion(
            "region start must be >=1 and end >= start".to_string(),
        ));
    }
    Ok((target.to_string(), start, end))
}

#[derive(Debug, Clone)]
struct FaiRecord {
    length: u64,
    offset: u64,
    line_bases: u64,
    line_width: u64,
}

fn read_fai(fai_path: &Path, target: &str) -> Result<Option<FaiRecord>, KiraError> {
    let file = File::open(fai_path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    for line in BufReader::new(file).lines() {
        let line = line.map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let cols: Vec<&str> = line.split('\t').collect();
        if cols.len() < 5 || cols[0] != target {
            continue;
        }
        let num = |i: usize| -> Result<u64, KiraError> {
            cols[i]
                .parse::<u64>()
                .map_err(|_| KiraError::Filesystem(format!("malformed .fai: {line}")))
        };
        return Ok(Some(FaiRecord {
            length: num(1)?,
            offset: num(2)?,
            line_bases: num(3)?,
            line_width: num(4)?,
        }));
    }
    Ok(None)
}

/// Extracts a region into a FASTA file. Uses a samtools-style `.fai` index
/// for plain FASTA or a pair of `.fai` and `.gzi` indexes for BGZF.
/// Falls back to reading sequentially when the indexes are absent.
pub fn extract_region(fasta: &Path, region: &str, output: &Path) -> Result<u64, KiraError> {
    let (target, start, end) = parse_region(region)?;
    let out_file = File::create(output).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut writer = BufWriter::with_capacity(IO_BUF, out_file);

    let sidecar = |ext: &str| {
        let mut path = fasta.as_os_str().to_owned();
        path.push(ext);
        PathBuf::from(path)
    };
    let fai_path = sidecar(".fai");
    let gzi_path = sidecar(".gzi");
    let compressed = is_gz(fasta);
    if (!compressed || gzi_path.is_file())
        && fai_path.is_file()
        && let Some(rec) = read_fai(&fai_path, &target)?
    {
        let emitted = extract_indexed(
            fasta,
            compressed.then_some(gzi_path.as_path()),
            &rec,
            &target,
            start,
            end,
            &mut writer,
        )?;
        writer
            .flush()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        return Ok(emitted);
    }

    let mut reader = open_text_reader(fasta)?;
    let mut line = Vec::new();
    let mut in_target = false;
    let mut seq = Vec::<u8>::new();
    let mut position = 0u64;
    loop {
        line.clear();
        let n = reader
            .read_until(b'\n', &mut line)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if n == 0 {
            break;
        }
        if line.first() == Some(&b'>') {
            if in_target {
                break;
            }
            trim_eol(&mut line);
            let header = &line[1..];
            let id_end = header
                .iter()
                .position(|b| b.is_ascii_whitespace())
                .unwrap_or(header.len());
            in_target = &header[..id_end] == target.as_bytes();
            continue;
        }
        if in_target {
            for base in line.iter().copied().filter(|b| !b.is_ascii_whitespace()) {
                position += 1;
                if position >= start {
                    seq.push(base);
                }
                if position == end {
                    break;
                }
            }
            if position == end {
                break;
            }
        }
    }
    if !seq.is_empty() {
        writeln!(writer, ">{target}:{start}-{position}")
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        write_wrapped(&mut writer, &seq)?;
    }
    writer
        .flush()
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    Ok(seq.len() as u64)
}

fn extract_indexed<W: Write>(
    fasta: &Path,
    gzi: Option<&Path>,
    rec: &FaiRecord,
    target: &str,
    start: u64,
    end: u64,
    writer: &mut W,
) -> Result<u64, KiraError> {
    if start > rec.length {
        return Ok(0);
    }
    let end = end.min(rec.length);
    let mut file = File::open(fasta).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let invalid_index = || KiraError::Filesystem("invalid FASTA index offsets".to_string());
    if rec.line_bases == 0 || rec.line_width < rec.line_bases {
        return Err(invalid_index());
    }
    let pos = |base0: u64| {
        (base0 / rec.line_bases)
            .checked_mul(rec.line_width)?
            .checked_add(rec.offset)?
            .checked_add(base0 % rec.line_bases)
    };
    let from = pos(start - 1).ok_or_else(invalid_index)?;
    let to = pos(end - 1)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(invalid_index)?;
    let mut reader: Box<dyn Read> = if let Some(gzi) = gzi {
        let (compressed, uncompressed) = gzi_block(gzi, from)
            .map_err(|err| KiraError::Filesystem(format!("{}: {err}", gzi.display())))?;
        file.seek(SeekFrom::Start(compressed))
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut decoder = MultiGzDecoder::new(file);
        let skip = from - uncompressed;
        let skipped = std::io::copy(&mut (&mut decoder).take(skip), &mut std::io::sink())
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if skipped != skip {
            return Err(invalid_index());
        }
        Box::new(decoder)
    } else {
        file.seek(SeekFrom::Start(from))
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Box::new(file)
    };
    let mut raw = Vec::new();
    reader
        .by_ref()
        .take(to - from)
        .read_to_end(&mut raw)
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    if raw.len() as u64 != to - from {
        return Err(invalid_index());
    }
    let seq: Vec<u8> = raw
        .into_iter()
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    if seq.len() as u64 != end - start + 1 {
        return Err(invalid_index());
    }
    writeln!(writer, ">{target}:{start}-{end}")
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    write_wrapped(writer, &seq)?;
    Ok(seq.len() as u64)
}

fn write_wrapped<W: Write>(writer: &mut W, seq: &[u8]) -> Result<(), KiraError> {
    for chunk in seq.chunks(60) {
        writer
            .write_all(chunk)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        writer
            .write_all(b"\n")
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    Ok(())
}

/// Find the BGZF block containing the specified uncompressed byte offset.
fn gzi_block(path: &Path, offset: u64) -> std::io::Result<(u64, u64)> {
    let mut file = File::open(path)?;
    let read_u64 = |file: &mut File| -> std::io::Result<u64> {
        let mut bytes = [0; 8];
        file.read_exact(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    };
    let mut high = read_u64(&mut file)?;
    let size = file.metadata()?.len();
    if size < 8 || (size - 8) % 16 != 0 || high != (size - 8) / 16 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid GZI length",
        ));
    }
    let mut low = 0;
    let mut block = (0, 0);
    while low < high {
        let index = low + (high - low) / 2;
        file.seek(SeekFrom::Start(8 + index * 16))?;
        let compressed = read_u64(&mut file)?;
        let uncompressed = read_u64(&mut file)?;
        if uncompressed <= offset {
            block = (compressed, uncompressed);
            low = index + 1;
        } else {
            high = index;
        }
    }
    Ok(block)
}

// ---------------------------------------------------------------------------
// mmCIF <-> PDB
// ---------------------------------------------------------------------------

/// Splits one CIF data line into tokens, honouring `'...'` and `"..."`
/// quoting (a quote only terminates a value when followed by whitespace).
pub fn cif_tokens(line: &str) -> Vec<String> {
    let bytes = line.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        if bytes[i] == b'#' {
            break;
        }
        if bytes[i] == b'\'' || bytes[i] == b'"' {
            let quote = bytes[i];
            let start = i + 1;
            let mut j = start;
            loop {
                if j >= bytes.len() {
                    break;
                }
                if bytes[j] == quote && (j + 1 >= bytes.len() || bytes[j + 1].is_ascii_whitespace())
                {
                    break;
                }
                j += 1;
            }
            out.push(line[start..j.min(bytes.len())].to_string());
            i = j + 1;
        } else {
            let start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            out.push(line[start..i].to_string());
        }
    }
    out
}

fn cif_value(v: Option<&str>) -> Option<&str> {
    match v {
        None | Some(".") | Some("?") | Some("") => None,
        Some(x) => Some(x),
    }
}

#[derive(Debug, Default)]
struct AtomSiteColumns {
    group: Option<usize>,
    id: Option<usize>,
    atom: Option<usize>,
    alt: Option<usize>,
    comp: Option<usize>,
    asym: Option<usize>,
    seq: Option<usize>,
    ins: Option<usize>,
    x: Option<usize>,
    y: Option<usize>,
    z: Option<usize>,
    occ: Option<usize>,
    b: Option<usize>,
    element: Option<usize>,
    charge: Option<usize>,
    model: Option<usize>,
}

impl AtomSiteColumns {
    fn from_headers(headers: &[String]) -> Self {
        let idx = |names: &[&str]| {
            names
                .iter()
                .find_map(|n| headers.iter().position(|h| h == n))
        };
        Self {
            group: idx(&["group_PDB"]),
            id: idx(&["id"]),
            atom: idx(&["auth_atom_id", "label_atom_id"]),
            alt: idx(&["label_alt_id"]),
            comp: idx(&["auth_comp_id", "label_comp_id"]),
            asym: idx(&["auth_asym_id", "label_asym_id"]),
            seq: idx(&["auth_seq_id", "label_seq_id"]),
            ins: idx(&["pdbx_PDB_ins_code"]),
            x: idx(&["Cartn_x"]),
            y: idx(&["Cartn_y"]),
            z: idx(&["Cartn_z"]),
            occ: idx(&["occupancy"]),
            b: idx(&["B_iso_or_equiv"]),
            element: idx(&["type_symbol"]),
            charge: idx(&["pdbx_formal_charge"]),
            model: idx(&["pdbx_PDB_model_num"]),
        }
    }
}

/// Converts the `_atom_site` loop of an mmCIF file to PDB format.
///
/// Emits MODEL/ENDMDL for multi-model entries, altLoc, insertion codes and
/// formal charges. Entries that do not fit the fixed-column PDB format
/// (multi-character chain ids, residue names longer than 3, more than 99 999
/// atoms or residue numbers above 9999) are rejected with
/// [`KiraError::Conversion`] rather than silently truncated.
pub fn cif_to_pdb(input: &Path, output: &Path) -> Result<u64, KiraError> {
    let mut reader = open_text_reader(input)?;
    let out = File::create(output).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut writer = BufWriter::with_capacity(IO_BUF, out);
    let mut in_atom_loop = false;
    let mut headers: Vec<String> = Vec::new();
    let mut cols = AtomSiteColumns::default();
    let mut atom_count = 0u64;
    let mut current_model: Option<String> = None;
    let mut model_open = false;
    let mut in_text_field = false;
    let mut pending: Vec<String> = Vec::new();

    let mut line = String::new();
    loop {
        line.clear();
        let n = reader
            .read_line(&mut line)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.starts_with(';') {
            // multi-line text field: not expected inside _atom_site, skip it
            in_text_field = !in_text_field;
            continue;
        }
        if in_text_field {
            continue;
        }
        let t = trimmed.trim();
        if t == "loop_" {
            in_atom_loop = false;
            headers.clear();
            continue;
        }
        if let Some(rest) = t.strip_prefix("_atom_site.") {
            headers.push(rest.split_whitespace().next().unwrap_or("").to_string());
            in_atom_loop = true;
            cols = AtomSiteColumns::from_headers(&headers);
            continue;
        }
        if !in_atom_loop {
            continue;
        }
        if t.starts_with('_') || t.starts_with('#') || t.starts_with("data_") {
            in_atom_loop = false;
            headers.clear();
            continue;
        }
        if t.is_empty() {
            continue;
        }
        pending.extend(cif_tokens(t));
        let complete = pending.len() / headers.len() * headers.len();
        for fields in pending[..complete].chunks_exact(headers.len()) {
            let get =
                |i: Option<usize>| cif_value(i.and_then(|i| fields.get(i)).map(String::as_str));

            let group = get(cols.group).unwrap_or("ATOM");
            if group != "ATOM" && group != "HETATM" {
                continue;
            }
            let model = get(cols.model).map(str::to_string);
            if model != current_model {
                if model_open {
                    writeln!(writer, "ENDMDL")
                        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
                    model_open = false;
                }
                if let Some(m) = &model {
                    writeln!(writer, "MODEL     {:>4}", m)
                        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
                    model_open = true;
                }
                current_model = model;
            }
            let pdb_line = format_pdb_atom(&cols, fields)?;
            writeln!(writer, "{pdb_line}").map_err(|err| KiraError::Filesystem(err.to_string()))?;
            atom_count += 1;
        }
        pending.drain(..complete);
    }
    if model_open {
        writeln!(writer, "ENDMDL").map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    writeln!(writer, "END").map_err(|err| KiraError::Filesystem(err.to_string()))?;
    writer
        .flush()
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    Ok(atom_count)
}

fn format_pdb_atom(cols: &AtomSiteColumns, fields: &[String]) -> Result<String, KiraError> {
    let get = |i: Option<usize>| cif_value(i.and_then(|i| fields.get(i)).map(String::as_str));
    let group = get(cols.group).unwrap_or("ATOM");
    let serial: i64 = get(cols.id).and_then(|v| v.parse().ok()).unwrap_or(0);
    if serial > 99_999 {
        return Err(KiraError::Conversion(format!(
            "atom serial {serial} exceeds the PDB limit of 99999"
        )));
    }
    let atom_name = get(cols.atom).unwrap_or("");
    let alt = get(cols.alt).unwrap_or(" ");
    let res_name = get(cols.comp).unwrap_or("UNK");
    if res_name.len() > 3 {
        return Err(KiraError::Conversion(format!(
            "residue name {res_name} does not fit the 3-character PDB field"
        )));
    }
    let chain = get(cols.asym).unwrap_or(" ");
    if chain.chars().count() > 1 {
        return Err(KiraError::Conversion(format!(
            "chain id {chain} does not fit the 1-character PDB field"
        )));
    }
    let res_seq: i64 = get(cols.seq).and_then(|v| v.parse().ok()).unwrap_or(0);
    if !(-999..=9999).contains(&res_seq) {
        return Err(KiraError::Conversion(format!(
            "residue number {res_seq} does not fit the PDB field"
        )));
    }
    let ins = get(cols.ins).unwrap_or(" ");
    let num = |i: Option<usize>, default: f64| -> f64 {
        get(i).and_then(|v| v.parse().ok()).unwrap_or(default)
    };
    let x = num(cols.x, 0.0);
    let y = num(cols.y, 0.0);
    let z = num(cols.z, 0.0);
    let occupancy = num(cols.occ, 1.0);
    let bfactor = num(cols.b, 0.0);
    let element = get(cols.element).unwrap_or("").to_ascii_uppercase();
    let charge = get(cols.charge)
        .and_then(|v| v.parse::<i32>().ok())
        .filter(|c| *c != 0)
        .map(|c| format!("{}{}", c.abs(), if c > 0 { '+' } else { '-' }))
        .unwrap_or_default();

    // Atom-name alignment: names of single-letter elements start in column 14,
    // two-letter elements (and 4-character names) in column 13.
    let atom_field = if atom_name.len() < 4 && element.len() < 2 {
        format!(" {:<3}", atom_name)
    } else {
        format!("{:<4}", atom_name)
    };
    Ok(format!(
        "{:<6}{:>5} {}{:>1}{:>3} {:>1}{:>4}{:>1}   {:>8.3}{:>8.3}{:>8.3}{:>6.2}{:>6.2}          {:>2}{:<2}",
        group,
        serial,
        atom_field,
        alt.chars().next().unwrap_or(' '),
        res_name,
        chain.chars().next().unwrap_or(' '),
        res_seq,
        ins.chars().next().unwrap_or(' '),
        x,
        y,
        z,
        occupancy,
        bfactor,
        element,
        charge
    ))
}

fn cif_quote(value: &str) -> String {
    if value.is_empty() {
        return ".".to_string();
    }
    if value.contains(['\'', '"']) || value.contains(char::is_whitespace) {
        if !value.contains('"') {
            format!("\"{value}\"")
        } else {
            format!("'{value}'")
        }
    } else {
        value.to_string()
    }
}

fn element_from_name(name: &str) -> String {
    let letters: String = name.chars().filter(|c| c.is_ascii_alphabetic()).collect();
    letters
        .chars()
        .next()
        .map(|c| c.to_ascii_uppercase().to_string())
        .unwrap_or_default()
}

/// Converts PDB ATOM/HETATM records (with MODEL blocks, altLoc and insertion
/// codes) into a minimal but valid mmCIF `_atom_site` loop. Short records
/// (older files without element/charge columns) are accepted.
pub fn pdb_to_cif(input: &Path, output: &Path) -> Result<u64, KiraError> {
    let reader = open_text_reader(input)?;
    let id = input
        .file_name()
        .and_then(|s| s.to_str())
        .map(|s| s.trim_end_matches(".gz"))
        .and_then(|s| {
            s.rsplit_once('.')
                .map(|(stem, _)| stem.to_string())
                .or_else(|| Some(s.to_string()))
        })
        .unwrap_or_else(|| "unknown".to_string());
    let out = File::create(output).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut writer = BufWriter::with_capacity(IO_BUF, out);
    let w = |writer: &mut BufWriter<File>, s: &str| -> Result<(), KiraError> {
        writeln!(writer, "{s}").map_err(|err| KiraError::Filesystem(err.to_string()))
    };
    w(&mut writer, &format!("data_{id}"))?;
    w(&mut writer, "#")?;
    w(&mut writer, &format!("_entry.id {}", cif_quote(&id)))?;
    w(&mut writer, "#")?;
    w(&mut writer, "loop_")?;
    for col in &[
        "group_PDB",
        "id",
        "type_symbol",
        "label_atom_id",
        "label_alt_id",
        "label_comp_id",
        "label_asym_id",
        "label_entity_id",
        "label_seq_id",
        "pdbx_PDB_ins_code",
        "Cartn_x",
        "Cartn_y",
        "Cartn_z",
        "occupancy",
        "B_iso_or_equiv",
        "pdbx_formal_charge",
        "auth_seq_id",
        "auth_comp_id",
        "auth_asym_id",
        "auth_atom_id",
        "pdbx_PDB_model_num",
    ] {
        w(&mut writer, &format!("_atom_site.{col}"))?;
    }
    let mut count = 0u64;
    let mut model = 1u32;
    let mut seen_model_record = false;
    for line in reader.lines() {
        let line = line.map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if line.starts_with("MODEL") {
            model = line
                .get(10..14)
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(if seen_model_record { model + 1 } else { 1 });
            seen_model_record = true;
            continue;
        }
        if !(line.starts_with("ATOM") || line.starts_with("HETATM")) {
            continue;
        }
        let padded = format!("{:<80}", line);
        let col = |a: usize, b: usize| padded[a..b].trim();
        let group = col(0, 6);
        let serial = col(6, 11);
        let atom = col(12, 16);
        let alt = col(16, 17);
        let res = col(17, 20);
        let chain = col(21, 22);
        let resseq = col(22, 26);
        let ins = col(26, 27);
        let x = col(30, 38);
        let y = col(38, 46);
        let z = col(46, 54);
        let occ = col(54, 60);
        let b = col(60, 66);
        let element = {
            let e = col(76, 78);
            if e.is_empty() {
                element_from_name(atom)
            } else {
                e.to_ascii_uppercase()
            }
        };
        let charge = {
            let c = col(78, 80);
            // PDB writes "2+" / "1-"; CIF wants "+2" / "-1" (or ?)
            if c.len() == 2 && c.ends_with(['+', '-']) {
                format!("{}{}", &c[1..], &c[..1])
            } else {
                "?".to_string()
            }
        };
        let seq_or_dot = if group == "HETATM" {
            ".".to_string()
        } else {
            resseq.to_string()
        };
        let empty_dot = |v: &str| {
            if v.is_empty() {
                ".".to_string()
            } else {
                cif_quote(v)
            }
        };
        w(
            &mut writer,
            &format!(
                "{} {} {} {} {} {} {} 1 {} {} {} {} {} {} {} {} {} {} {} {} {}",
                group,
                if serial.is_empty() { "." } else { serial },
                empty_dot(&element),
                cif_quote(atom),
                empty_dot(alt),
                cif_quote(res),
                empty_dot(chain),
                empty_dot(&seq_or_dot),
                empty_dot(ins),
                if x.is_empty() { "?" } else { x },
                if y.is_empty() { "?" } else { y },
                if z.is_empty() { "?" } else { z },
                if occ.is_empty() { "1.00" } else { occ },
                if b.is_empty() { "0.00" } else { b },
                charge,
                empty_dot(resseq),
                cif_quote(res),
                empty_dot(chain),
                cif_quote(atom),
                model
            ),
        )?;
        count += 1;
    }
    w(&mut writer, "#")?;
    writer
        .flush()
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    Ok(count)
}
