use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;

use flate2::read::MultiGzDecoder;
use serde::Serialize;

use crate::error::KiraError;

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

pub fn extract_region(fasta: &Path, region: &str, output: &Path) -> Result<u64, KiraError> {
    let (target, start, end) = parse_region(region)?;
    let reader = open_text_reader(fasta)?;
    let out_file = File::create(output).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut writer = BufWriter::new(out_file);

    let mut current_id: Option<String> = None;
    let mut current_seq = Vec::<u8>::new();
    let mut emitted = 0u64;

    for line in reader.lines() {
        let line = line.map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if line.starts_with('>') {
            if let Some(id) = current_id.take() {
                emitted += emit_region(&mut writer, &id, &current_seq, &target, start, end)?;
            }
            current_seq.clear();
            let header = line.trim_start_matches('>');
            let id = header
                .split_whitespace()
                .next()
                .unwrap_or(header)
                .to_string();
            current_id = Some(id);
        } else {
            current_seq.extend(line.bytes().filter(|b| !b.is_ascii_whitespace()));
        }
    }
    if let Some(id) = current_id.take() {
        emitted += emit_region(&mut writer, &id, &current_seq, &target, start, end)?;
    }
    writer
        .flush()
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    Ok(emitted)
}

pub fn cif_to_pdb(input: &Path, output: &Path) -> Result<u64, KiraError> {
    let reader = open_text_reader(input)?;
    let out = File::create(output).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut writer = BufWriter::new(out);
    let mut in_atom_loop = false;
    let mut headers: Vec<String> = Vec::new();
    let mut atom_count = 0u64;

    for line in reader.lines() {
        let line = line.map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let trimmed = line.trim();
        if trimmed == "loop_" {
            in_atom_loop = false;
            headers.clear();
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("_atom_site.") {
            headers.push(rest.to_string());
            in_atom_loop = true;
            continue;
        }
        if in_atom_loop {
            if trimmed.starts_with('_') || trimmed.starts_with('#') {
                in_atom_loop = false;
                headers.clear();
                continue;
            }
            if trimmed.is_empty() {
                continue;
            }
            let fields: Vec<&str> = trimmed.split_whitespace().collect();
            if fields.len() < headers.len() {
                continue;
            }
            if let Some(pdb_line) = format_pdb_atom(&headers, &fields) {
                writeln!(writer, "{pdb_line}")
                    .map_err(|err| KiraError::Filesystem(err.to_string()))?;
                atom_count += 1;
            }
        }
    }
    writeln!(writer, "END").map_err(|err| KiraError::Filesystem(err.to_string()))?;
    writer
        .flush()
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    Ok(atom_count)
}

fn detect_format(path: &Path) -> Result<String, KiraError> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    let stripped = name.trim_end_matches(".gz").to_string();
    if stripped.ends_with(".fa") || stripped.ends_with(".fasta") || stripped.ends_with(".fna") {
        Ok("fasta".to_string())
    } else if stripped.ends_with(".fq") || stripped.ends_with(".fastq") {
        Ok("fastq".to_string())
    } else {
        Err(KiraError::SrrConversion(format!(
            "cannot detect sequence format from filename: {}",
            path.display()
        )))
    }
}

fn open_text_reader(path: &Path) -> Result<Box<dyn BufRead>, KiraError> {
    let file = File::open(path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let is_gz = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("gz"));
    if is_gz {
        Ok(Box::new(BufReader::with_capacity(
            64 * 1024,
            MultiGzDecoder::new(file),
        )))
    } else {
        Ok(Box::new(BufReader::with_capacity(64 * 1024, file)))
    }
}

fn stats_fasta(reader: Box<dyn BufRead>, format: String) -> Result<SequenceStats, KiraError> {
    let mut records = 0u64;
    let mut lengths: Vec<u64> = Vec::new();
    let mut total_bases: u64 = 0;
    let mut gc: u64 = 0;
    let mut current_len: u64 = 0;
    let mut current_gc: u64 = 0;

    for line in reader.lines() {
        let line = line.map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if line.starts_with('>') {
            if records > 0 {
                lengths.push(current_len);
                total_bases += current_len;
                gc += current_gc;
            }
            records += 1;
            current_len = 0;
            current_gc = 0;
            continue;
        }
        for b in line.bytes() {
            if b.is_ascii_whitespace() {
                continue;
            }
            current_len += 1;
            if matches!(b, b'g' | b'G' | b'c' | b'C') {
                current_gc += 1;
            }
        }
    }
    if records > 0 {
        lengths.push(current_len);
        total_bases += current_len;
        gc += current_gc;
    }
    finalize_stats(format, records, lengths, total_bases, gc)
}

fn stats_fastq(reader: Box<dyn BufRead>, format: String) -> Result<SequenceStats, KiraError> {
    let mut records = 0u64;
    let mut lengths: Vec<u64> = Vec::new();
    let mut total_bases: u64 = 0;
    let mut gc: u64 = 0;

    let mut lines = reader.lines();
    loop {
        let header = match lines.next() {
            Some(Ok(l)) => l,
            Some(Err(err)) => return Err(KiraError::Filesystem(err.to_string())),
            None => break,
        };
        if header.is_empty() {
            continue;
        }
        let seq = lines
            .next()
            .ok_or_else(|| KiraError::SrrConversion("invalid FASTQ".to_string()))?
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let _plus = lines
            .next()
            .ok_or_else(|| KiraError::SrrConversion("invalid FASTQ".to_string()))?
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let _qual = lines
            .next()
            .ok_or_else(|| KiraError::SrrConversion("invalid FASTQ".to_string()))?
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        records += 1;
        let len = seq.len() as u64;
        lengths.push(len);
        total_bases += len;
        for b in seq.bytes() {
            if matches!(b, b'g' | b'G' | b'c' | b'C') {
                gc += 1;
            }
        }
    }
    finalize_stats(format, records, lengths, total_bases, gc)
}

fn finalize_stats(
    format: String,
    records: u64,
    mut lengths: Vec<u64>,
    total_bases: u64,
    gc: u64,
) -> Result<SequenceStats, KiraError> {
    if records == 0 {
        return Ok(SequenceStats {
            format,
            ..Default::default()
        });
    }
    let min_length = *lengths.iter().min().unwrap();
    let max_length = *lengths.iter().max().unwrap();
    let mean_length = total_bases as f64 / records as f64;
    lengths.sort_unstable_by(|a, b| b.cmp(a));
    let half = total_bases / 2;
    let mut acc: u64 = 0;
    let mut n50 = 0u64;
    for l in &lengths {
        acc += *l;
        if acc >= half {
            n50 = *l;
            break;
        }
    }
    let gc_percent = if total_bases > 0 {
        (gc as f64 / total_bases as f64) * 100.0
    } else {
        0.0
    };
    Ok(SequenceStats {
        format,
        records,
        total_bases,
        min_length,
        max_length,
        mean_length,
        n50,
        gc_percent,
    })
}

fn parse_region(region: &str) -> Result<(String, u64, u64), KiraError> {
    let (target, rest) = region
        .split_once(':')
        .ok_or_else(|| KiraError::SrrConversion("region must be CHR:START-END".to_string()))?;
    let (start, end) = rest
        .split_once('-')
        .ok_or_else(|| KiraError::SrrConversion("region must be CHR:START-END".to_string()))?;
    let start: u64 = start
        .parse()
        .map_err(|_| KiraError::SrrConversion("invalid region start".to_string()))?;
    let end: u64 = end
        .parse()
        .map_err(|_| KiraError::SrrConversion("invalid region end".to_string()))?;
    if start == 0 || end < start {
        return Err(KiraError::SrrConversion(
            "region start must be >=1 and end >= start".to_string(),
        ));
    }
    Ok((target.to_string(), start, end))
}

fn emit_region<W: Write>(
    writer: &mut W,
    id: &str,
    seq: &[u8],
    target: &str,
    start: u64,
    end: u64,
) -> Result<u64, KiraError> {
    if id != target {
        return Ok(0);
    }
    if (start as usize) > seq.len() {
        return Ok(0);
    }
    let s = (start - 1) as usize;
    let e = (end as usize).min(seq.len());
    let slice = &seq[s..e];
    writeln!(writer, ">{id}:{start}-{end}")
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    for chunk in slice.chunks(60) {
        writer
            .write_all(chunk)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        writer
            .write_all(b"\n")
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    Ok(slice.len() as u64)
}

fn format_pdb_atom(headers: &[String], fields: &[&str]) -> Option<String> {
    let idx = |name: &str| headers.iter().position(|h| h == name);
    let group = fields.get(idx("group_PDB")?)?;
    if *group != "ATOM" && *group != "HETATM" {
        return None;
    }
    let atom_id: i32 = fields
        .get(idx("id")?)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let atom_name = fields.get(idx("auth_atom_id").unwrap_or(idx("label_atom_id")?))?;
    let res_name = fields.get(idx("auth_comp_id").unwrap_or(idx("label_comp_id")?))?;
    let chain = fields.get(idx("auth_asym_id").unwrap_or(idx("label_asym_id")?))?;
    let res_seq: i32 = fields
        .get(idx("auth_seq_id").unwrap_or(idx("label_seq_id")?))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let x: f64 = fields
        .get(idx("Cartn_x")?)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0);
    let y: f64 = fields
        .get(idx("Cartn_y")?)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0);
    let z: f64 = fields
        .get(idx("Cartn_z")?)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0);
    let occupancy: f64 = fields
        .get(idx("occupancy")?)
        .and_then(|v| v.parse().ok())
        .unwrap_or(1.0);
    let bfactor: f64 = fields
        .get(idx("B_iso_or_equiv")?)
        .and_then(|v| v.parse().ok())
        .unwrap_or(0.0);
    let element = fields.get(idx("type_symbol")?).copied().unwrap_or("");

    let trimmed_atom = atom_name.trim_matches('"');
    let atom_field = if trimmed_atom.len() < 4 {
        format!(" {:<3}", trimmed_atom)
    } else {
        format!("{:<4}", trimmed_atom)
    };
    Some(format!(
        "{:<6}{:>5} {:<4} {:>3} {:>1}{:>4}    {:>8.3}{:>8.3}{:>8.3}{:>6.2}{:>6.2}          {:>2}",
        group, atom_id, atom_field, res_name, chain, res_seq, x, y, z, occupancy, bfactor, element
    ))
}

pub fn pdb_to_cif(input: &Path, output: &Path) -> Result<u64, KiraError> {
    let file = File::open(input).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut buf = String::new();
    BufReader::new(file)
        .read_to_string(&mut buf)
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let id = input
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("unknown");
    let out = File::create(output).map_err(|err| KiraError::Filesystem(err.to_string()))?;
    let mut writer = BufWriter::new(out);
    writeln!(writer, "data_{id}").map_err(|err| KiraError::Filesystem(err.to_string()))?;
    writeln!(writer, "loop_").map_err(|err| KiraError::Filesystem(err.to_string()))?;
    for col in &[
        "group_PDB",
        "id",
        "label_atom_id",
        "label_comp_id",
        "label_asym_id",
        "label_seq_id",
        "Cartn_x",
        "Cartn_y",
        "Cartn_z",
        "occupancy",
        "B_iso_or_equiv",
        "type_symbol",
    ] {
        writeln!(writer, "_atom_site.{col}")
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    }
    let mut count = 0u64;
    for line in buf.lines() {
        if !(line.starts_with("ATOM") || line.starts_with("HETATM")) {
            continue;
        }
        if line.len() < 78 {
            continue;
        }
        let group = line[0..6].trim();
        let id = line[6..11].trim();
        let atom = line[12..16].trim();
        let res = line[17..20].trim();
        let chain = line[21..22].trim();
        let resseq = line[22..26].trim();
        let x = line[30..38].trim();
        let y = line[38..46].trim();
        let z = line[46..54].trim();
        let occ = line[54..60].trim();
        let b = line[60..66].trim();
        let element = if line.len() >= 78 {
            line[76..78].trim()
        } else {
            ""
        };
        writeln!(
            writer,
            "{group} {id} {atom} {res} {chain} {resseq} {x} {y} {z} {occ} {b} {element}"
        )
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        count += 1;
    }
    writer
        .flush()
        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
    Ok(count)
}
