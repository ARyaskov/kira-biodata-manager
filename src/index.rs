use std::collections::BTreeMap;
use std::path::Path;

use rusqlite::{Connection, params};
use serde::Serialize;
use serde_json::Value;
use walkdir::WalkDir;

use crate::error::KiraError;
use crate::store::{Metadata, Store};

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS datasets (
    dataset_type  TEXT NOT NULL,
    id            TEXT NOT NULL,
    source        TEXT NOT NULL,
    format        TEXT NOT NULL DEFAULT '',
    resolved_path TEXT NOT NULL,
    downloaded_at TEXT NOT NULL,
    tool          TEXT NOT NULL,
    organism      TEXT,
    name          TEXT,
    extra_json    TEXT,
    PRIMARY KEY (dataset_type, id, format)
);
CREATE INDEX IF NOT EXISTS idx_datasets_organism ON datasets(organism);
CREATE INDEX IF NOT EXISTS idx_datasets_name ON datasets(name);
CREATE INDEX IF NOT EXISTS idx_datasets_source ON datasets(source);

CREATE TABLE IF NOT EXISTS xrefs (
    src_type TEXT NOT NULL,
    src_id   TEXT NOT NULL,
    db       TEXT NOT NULL,
    target   TEXT NOT NULL,
    PRIMARY KEY (src_type, src_id, db, target)
);
CREATE INDEX IF NOT EXISTS idx_xrefs_target ON xrefs(target);

CREATE TABLE IF NOT EXISTS doi_links (
    doi             TEXT NOT NULL,
    dataset_type    TEXT NOT NULL,
    dataset_id      TEXT NOT NULL,
    PRIMARY KEY (doi, dataset_type, dataset_id)
);
CREATE INDEX IF NOT EXISTS idx_doi_links_dataset ON doi_links(dataset_type, dataset_id);
"#;

#[derive(Debug, Clone, Serialize)]
pub struct SearchHit {
    pub dataset_type: String,
    pub id: String,
    pub source: String,
    pub format: Option<String>,
    pub resolved_path: String,
    pub organism: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct XrefHit {
    pub db: String,
    pub target: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct DoiTreeNode {
    pub doi: String,
    pub children: Vec<DoiTreeChild>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DoiTreeChild {
    pub dataset_type: String,
    pub id: String,
}

pub struct Index {
    conn: Connection,
}

impl Index {
    pub fn open(store: &Store) -> Result<Self, KiraError> {
        let path = Self::index_path(store);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        let mut conn =
            Connection::open(&path).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let tx = conn
            .transaction()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let old_schema: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('datasets') WHERE name='format' AND pk=0)",
            [],
            |row| row.get(0),
        ).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if old_schema {
            tx.execute_batch(
                "DROP INDEX IF EXISTS idx_datasets_organism;
                 DROP INDEX IF EXISTS idx_datasets_name;
                 DROP INDEX IF EXISTS idx_datasets_source;
                 ALTER TABLE datasets RENAME TO datasets_v1;",
            )
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        tx.execute_batch(SCHEMA_SQL)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        if old_schema {
            tx.execute_batch(
                "INSERT INTO datasets SELECT dataset_type,id,source,coalesce(format,''),resolved_path,downloaded_at,tool,organism,name,extra_json FROM datasets_v1;
                 DROP TABLE datasets_v1;",
            ).map_err(|err| KiraError::Filesystem(err.to_string()))?;
        }
        tx.commit()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(Self { conn })
    }

    pub fn open_in_memory() -> Result<Self, KiraError> {
        let conn =
            Connection::open_in_memory().map_err(|err| KiraError::Filesystem(err.to_string()))?;
        conn.execute_batch(SCHEMA_SQL)
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(Self { conn })
    }

    pub fn index_path(store: &Store) -> std::path::PathBuf {
        store.project_root().as_std_path().join("index.db")
    }

    pub fn rebuild(&mut self, store: &Store) -> Result<IndexReport, KiraError> {
        let tx = self
            .conn
            .transaction()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        tx.execute("DELETE FROM datasets", [])
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        tx.execute("DELETE FROM xrefs", [])
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        tx.execute("DELETE FROM doi_links", [])
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;

        let metadata = Store::list_metadata(store.project_root())?;
        let mut count = 0usize;
        for meta in &metadata {
            let (organism, name, extra) = enrich_metadata(meta);
            tx.execute(
                "INSERT OR REPLACE INTO datasets (dataset_type, id, source, format, resolved_path, downloaded_at, tool, organism, name, extra_json) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    meta.dataset_type,
                    meta.id,
                    meta.source,
                    meta.format.as_deref().unwrap_or(""),
                    meta.resolved_path,
                    meta.downloaded_at,
                    meta.tool,
                    organism,
                    name,
                    extra,
                ],
            )
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
            insert_xrefs(&tx, meta)?;
            count += 1;
        }
        for (doi, links) in collect_doi_links(store) {
            for (kind, id) in links {
                tx.execute(
                    "INSERT OR REPLACE INTO doi_links (doi, dataset_type, dataset_id) VALUES (?1, ?2, ?3)",
                    params![doi, kind, id],
                )
                .map_err(|err| KiraError::Filesystem(err.to_string()))?;
            }
        }
        tx.commit()
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        Ok(IndexReport { indexed: count })
    }

    pub fn search(&self, query: &str, limit: usize) -> Result<Vec<SearchHit>, KiraError> {
        let pattern = format!("%{}%", query.to_lowercase());
        let mut stmt = self
            .conn
            .prepare(
                "SELECT dataset_type, id, source, nullif(format,''), resolved_path, organism, name \
                 FROM datasets \
                 WHERE LOWER(id) LIKE ?1 \
                    OR LOWER(IFNULL(name,'')) LIKE ?1 \
                    OR LOWER(IFNULL(organism,'')) LIKE ?1 \
                    OR LOWER(source) LIKE ?1 \
                 ORDER BY dataset_type, id, format \
                 LIMIT ?2",
            )
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let rows = stmt
            .query_map(params![pattern, limit as i64], |row| {
                Ok(SearchHit {
                    dataset_type: row.get(0)?,
                    id: row.get(1)?,
                    source: row.get(2)?,
                    format: row.get(3)?,
                    resolved_path: row.get(4)?,
                    organism: row.get(5)?,
                    name: row.get(6)?,
                })
            })
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|err| KiraError::Filesystem(err.to_string()))?);
        }
        Ok(out)
    }

    pub fn xrefs(&self, dataset_type: &str, id: &str) -> Result<Vec<XrefHit>, KiraError> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT db, target FROM xrefs WHERE src_type = ?1 AND src_id = ?2 ORDER BY db, target",
            )
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let rows = stmt
            .query_map(params![dataset_type, id], |row| {
                Ok(XrefHit {
                    db: row.get(0)?,
                    target: row.get(1)?,
                })
            })
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|err| KiraError::Filesystem(err.to_string()))?);
        }
        Ok(out)
    }

    pub fn doi_tree(&self, doi: &str) -> Result<DoiTreeNode, KiraError> {
        let mut stmt = self
            .conn
            .prepare("SELECT dataset_type, dataset_id FROM doi_links WHERE doi = ?1 ORDER BY dataset_type, dataset_id")
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let rows = stmt
            .query_map(params![doi], |row| {
                Ok(DoiTreeChild {
                    dataset_type: row.get(0)?,
                    id: row.get(1)?,
                })
            })
            .map_err(|err| KiraError::Filesystem(err.to_string()))?;
        let mut children = Vec::new();
        for r in rows {
            children.push(r.map_err(|err| KiraError::Filesystem(err.to_string()))?);
        }
        Ok(DoiTreeNode {
            doi: doi.to_string(),
            children,
        })
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexReport {
    pub indexed: usize,
}

fn enrich_metadata(meta: &Metadata) -> (Option<String>, Option<String>, Option<String>) {
    let path = match meta.dataset_type.as_str() {
        "uniprot" => Path::new(&meta.resolved_path).join("metadata.json"),
        "expression" | "expression10x" => Path::new(&meta.resolved_path)
            .join("metadata")
            .join("metadata.json"),
        _ => return (None, None, None),
    };
    let Ok(content) = std::fs::read_to_string(&path) else {
        return (None, None, None);
    };
    let Ok(value) = serde_json::from_str::<Value>(&content) else {
        return (None, None, None);
    };
    let organism = value
        .get("organism")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let name = value
        .get("protein_name")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let extra = serde_json::to_string(&value).ok();
    (organism, name, extra)
}

fn insert_xrefs(tx: &rusqlite::Transaction, meta: &Metadata) -> Result<(), KiraError> {
    if meta.dataset_type != "uniprot" {
        return Ok(());
    }
    let path = Path::new(&meta.resolved_path).join("metadata.json");
    let Ok(content) = std::fs::read_to_string(&path) else {
        return Ok(());
    };
    let Ok(value) = serde_json::from_str::<Value>(&content) else {
        return Ok(());
    };
    if let Some(refs) = value.get("cross_references") {
        for (db, list) in refs.as_object().into_iter().flatten() {
            if let Some(arr) = list.as_array() {
                for item in arr {
                    if let Some(target) = item.as_str() {
                        tx.execute(
                            "INSERT OR REPLACE INTO xrefs (src_type, src_id, db, target) VALUES (?1, ?2, ?3, ?4)",
                            params![meta.dataset_type, meta.id, db, target],
                        )
                        .map_err(|err| KiraError::Filesystem(err.to_string()))?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn collect_doi_links(store: &Store) -> BTreeMap<String, Vec<(String, String)>> {
    let mut map: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    let doi_root = store.project_root().as_std_path().join("doi");
    if !doi_root.exists() {
        return map;
    }
    for entry in WalkDir::new(&doi_root)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_type().is_file()
                && e.file_name()
                    .to_str()
                    .is_some_and(|n| n == "doi_resolution.json")
        })
    {
        let Ok(content) = std::fs::read_to_string(entry.path()) else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(&content) else {
            continue;
        };
        let Some(doi) = value.get("doi").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(targets) = value.get("resolved_targets").and_then(|v| v.as_array()) else {
            continue;
        };
        for t in targets {
            let (Some(dt), Some(id)) = (
                t.get("dataset_type").and_then(|v| v.as_str()),
                t.get("id").and_then(|v| v.as_str()),
            ) else {
                continue;
            };
            map.entry(doi.to_string())
                .or_default()
                .push((dt.to_string(), id.to_string()));
        }
    }
    map
}
