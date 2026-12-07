//! What a rewrite reads from: the source relation handed to DuckDB.
//!
//! The rewrite never opens a source table for writing. Every variant here is
//! a read: a DuckDB table function over the source's files or metadata, or a
//! Parquet file staged by `scripts/reference_reader.py` for formats DuckDB
//! can't read in this build (Delta, Hudi MOR snapshots, ORC).

use dlm_model::ids::ObjectUrl;
use dlm_model::value::Value;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// One source data file with its partition values from the catalog (Glue,
/// HMS, a JSON catalog, Delta `partitionValues`), never parsed from the
/// path. That is what makes non-`k=v` layouts work: the values ride along in
/// a `VALUES` join keyed by file name.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceFile {
    pub path: ObjectUrl,
    /// Bytes, for batch sizing; 0 when unknown.
    #[serde(default)]
    pub size: u64,
    /// `(DuckLake column name, value)`; the value is cast to the planned
    /// column type.
    #[serde(default)]
    pub partition: Vec<(String, Value)>,
}

impl SourceFile {
    pub fn new(path: ObjectUrl) -> Self {
        SourceFile {
            path,
            size: 0,
            partition: vec![],
        }
    }

    pub fn with_partition(mut self, values: Vec<(String, Value)>) -> Self {
        self.partition = values;
        self
    }

    pub fn with_size(mut self, size: u64) -> Self {
        self.size = size;
        self
    }
}

/// How DuckDB reads the source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum RelationKind {
    /// `iceberg_scan('<metadata.json or table root>', <options>)`. Applies
    /// position deletes, DVs and equality deletes.
    IcebergScan {
        metadata: String,
        /// Extra named arguments, verbatim (`snapshot_from_id => 123`).
        #[serde(default)]
        options: Vec<String>,
    },
    /// `read_parquet([...], union_by_name = true, hive_partitioning = false)`.
    Parquet { files: Vec<SourceFile> },
    /// `read_csv([...])` for Hive text tables. With `all_varchar` every
    /// column is read as text and cast to the planned type in the
    /// projection, so DuckDB's type sniffing never decides a column type.
    Csv {
        files: Vec<SourceFile>,
        /// Extra named arguments, verbatim (`delim = '\x01'`, `header = false`,
        /// `nullstr = '\N'`, `columns = {...}`).
        #[serde(default)]
        options: Vec<String>,
        #[serde(default = "yes")]
        all_varchar: bool,
    },
    /// `read_json([...])` (JSON-lines Hive tables).
    Json {
        files: Vec<SourceFile>,
        #[serde(default)]
        options: Vec<String>,
    },
    /// Materialised to one Parquet file by `scripts/reference_reader.py`
    /// (`--format delta|hudi|orc|iceberg|hive`), then read with
    /// `read_parquet`. Staged under `RewriteConfig::staging_dir`, never next
    /// to the source.
    Staged {
        format: String,
        location: String,
        #[serde(default)]
        metadata: Option<String>,
        /// `--partitions` JSON for `hive`/`orc` directory layouts.
        #[serde(default)]
        partitions: Option<String>,
    },
    /// Any DuckDB relation, with setup statements (secrets, LOADs).
    Sql {
        name: String,
        #[serde(default)]
        setup_sql: Vec<String>,
        relation: String,
    },
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceRelation {
    pub kind: RelationKind,
    /// Per-column SQL overrides keyed by DuckLake column name, evaluated over
    /// the source row aliased `__s` (e.g. Delta name-mode physical names:
    /// `"name" -> __s."col-5f2a"`).
    #[serde(default)]
    pub column_exprs: BTreeMap<String, String>,
    /// For relation sources (Iceberg, staged, SQL): batch by the distinct
    /// values of these source columns. `None` uses the plan's identity
    /// partition columns; an empty list means one batch.
    #[serde(default)]
    pub batch_by: Option<Vec<String>>,
}

impl SourceRelation {
    pub fn new(kind: RelationKind) -> Self {
        SourceRelation {
            kind,
            column_exprs: BTreeMap::new(),
            batch_by: None,
        }
    }

    pub fn iceberg(metadata: impl Into<String>) -> Self {
        Self::new(RelationKind::IcebergScan {
            metadata: metadata.into(),
            options: vec![],
        })
    }

    pub fn parquet(files: Vec<SourceFile>) -> Self {
        Self::new(RelationKind::Parquet { files })
    }

    pub fn csv(files: Vec<SourceFile>, options: Vec<String>) -> Self {
        Self::new(RelationKind::Csv {
            files,
            options,
            all_varchar: true,
        })
    }

    pub fn json(files: Vec<SourceFile>, options: Vec<String>) -> Self {
        Self::new(RelationKind::Json { files, options })
    }

    pub fn staged(format: impl Into<String>, location: impl Into<String>) -> Self {
        Self::new(RelationKind::Staged {
            format: format.into(),
            location: location.into(),
            metadata: None,
            partitions: None,
        })
    }

    pub fn files(&self) -> Option<&[SourceFile]> {
        match &self.kind {
            RelationKind::Parquet { files } | RelationKind::Csv { files, .. } | RelationKind::Json { files, .. } => {
                Some(files)
            }
            _ => None,
        }
    }

    /// Short name for reports and commit_extra_info.
    pub fn label(&self) -> String {
        match &self.kind {
            RelationKind::IcebergScan { .. } => "iceberg_scan".into(),
            RelationKind::Parquet { .. } => "read_parquet".into(),
            RelationKind::Csv { .. } => "read_csv".into(),
            RelationKind::Json { .. } => "read_json".into(),
            RelationKind::Staged { format, .. } => format!("reference_reader:{format}"),
            RelationKind::Sql { name, .. } => name.clone(),
        }
    }
}
