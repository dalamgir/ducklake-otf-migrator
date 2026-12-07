//! Hive reader: partitions and locations from the catalog, file listing
//! inside catalog locations only, ACID detection, footer drift checks.
//!
//! ```text
//! let reader = HiveReader::new(storage);
//! let HiveLoad { table, footers, excluded } = reader.load_with_footers(&locator, &opts).await?;
//! // or, through the trait: reader.load(&locator, &opts).await?
//! ```
//!
//! Design: "Per-format readers > Hive", answers 9 and 14. Decisions here:
//!
//! * Truth is the catalog. The schema comes from the locator's
//!   `dlm.hive.columns` / `dlm.hive.partition_keys` properties (written by
//!   dlm-discovery from Glue, HMS or Unity) and partitions from
//!   `TableLocator::hive_partitions`. Files are listed only inside each
//!   registered partition location (the table root when unpartitioned).
//! * Catalog-less tables (prefix scan, Unity Parquet tables) get partitions
//!   from `k=v` directories under the root and, without catalog columns, a
//!   schema inferred from the footers. Both are flagged low confidence: a
//!   `LostFeature` blocker (the planner reports it as a warning) and the
//!   `dlm.hive.partitions_inferred` property.
//! * Excluded objects (`_*`, `.*`, `_temporary`, `.hive-staging*`, zero-byte
//!   files) are listed in the `dlm.excluded_files` property (JSON array of
//!   `{url, reason}`; [`excluded_files`] reads it) for the plan report.
//! * Every Parquet footer is read. A column whose file type DuckLake's
//!   add-files type checker would not accept into the catalog type is
//!   `TypeDrift` (file binding `NeedsRewrite`, one blocker per file); see
//!   [`duck`]. Files lacking a column are fine.
//! * Bindings are `ByName` per file: data columns by their spelling in that
//!   file (Hive is case-insensitive), partition keys as `is_partition`
//!   entries named as in the file's path. DuckLake reads `is_partition`
//!   values only from the path, so a partition is metadata-only only when
//!   DuckDB's own path parser yields the catalog's values from the file's
//!   path ([`layout`]). Locations that don't (non-`k=v` layouts) get a
//!   `NonHivePartitionLayout` blocker and route to rewrite until upstream
//!   fix #1. `k=v` locations outside the table root are fine; their files
//!   keep absolute paths (the writer stores paths outside the root absolute).
//! * Partition values are typed from the catalog (`__HIVE_DEFAULT_PARTITION__`
//!   is NULL); a catalog value that is still a string for a typed key is
//!   retyped here.
//! * Non-Parquet input formats and files that aren't Parquet get
//!   `NonParquetFiles` blockers; ACID tables a `HiveAcid` blocker. Neither is
//!   listed further than needed.
//! * Field ids come from `allocate_field_ids` over data columns then
//!   partition keys, seeded with known ids for re-plans
//!   ([`HiveReader::with_known_field_ids`]).

pub mod duck;
pub mod layout;
pub mod schema;

use crate::layout::{exclusion_reason, parse_hive_path, unescape};
use async_trait::async_trait;
use dlm_discovery::classify::{StorageFormat, is_acid};
use dlm_discovery::hive_types::{
    HIVE_DEFAULT_PARTITION, HiveColumn, infer_partition_type, parse_hive_type, typed_value,
};
use dlm_discovery::props;
use dlm_model::footer::FooterInfo;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::reader::{LoadOptions, SourceReader};
use dlm_model::schema::{DataType, Field, FieldId, FieldIdSource, Schema, SchemaId, allocate_field_ids};
use dlm_model::table::{
    Blocker, BlockerKind, BlockerScope, ColumnBinding, Commit, DataFile, FileFormat, OpKind, PartitionField,
    PartitionSpec, RewriteReason, SourceFormat, SourceTable, SpecId, TableLocator, Transform, TsSource,
};
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use dlm_storage::{ObjectMeta, Storage};
use futures_util::StreamExt;
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

/// Source id of the synthetic latest-state commit.
pub const LATEST_SOURCE_ID: &str = "hive-latest";

/// An object seen in a partition location but not registered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExcludedFile {
    pub url: ObjectUrl,
    pub reason: String,
}

/// What [`HiveReader::load_with_footers`] returns: the table, the footers it
/// read (keyed by file, for the planner) and the excluded objects.
#[derive(Debug, Clone)]
pub struct HiveLoad {
    pub table: SourceTable,
    pub footers: HashMap<ObjectUrl, FooterInfo>,
    pub excluded: Vec<ExcludedFile>,
}

/// Reads Hive tables. Read-only.
#[derive(Debug, Clone)]
pub struct HiveReader {
    storage: Arc<Storage>,
    known_ids: BTreeMap<String, FieldId>,
    concurrency: usize,
}

/// The excluded objects a Hive [`SourceTable`] recorded (empty for others).
pub fn excluded_files(t: &SourceTable) -> Vec<ExcludedFile> {
    let Some(raw) = t.properties.get(props::EXCLUDED_FILES) else {
        return vec![];
    };
    let v: Vec<serde_json::Value> = serde_json::from_str(raw).unwrap_or_default();
    v.into_iter()
        .filter_map(|e| {
            Some(ExcludedFile {
                url: ObjectUrl::parse(e.get("url")?.as_str()?).ok()?,
                reason: e.get("reason")?.as_str()?.to_string(),
            })
        })
        .collect()
}

/// `k=v` directory segments, in path order.
type KvSegments = Vec<(String, String)>;

/// Inferred partitions, their keys and types, excluded objects, blockers.
type Inferred = (Vec<Part>, Vec<(String, DataType)>, Vec<ExcludedFile>, Vec<Blocker>);

/// One partition to read.
#[derive(Debug, Clone)]
struct Part {
    values: Vec<Value>,
    location: ObjectUrl,
    input_format: Option<String>,
    /// Problem with the location's `k=v` segments, if any.
    layout_problem: Option<String>,
    /// Partition key spellings in the path, per key (for `is_partition`).
    path_keys: Vec<String>,
    /// Already listed (inferred partitions come from one root listing).
    files: Option<Vec<ObjectMeta>>,
}

fn parse_cols(locator: &TableLocator, key: &str) -> Result<Option<Vec<HiveColumn>>> {
    match locator.properties.get(key) {
        None => Ok(None),
        Some(s) => serde_json::from_str(s)
            .map(Some)
            .map_err(|e| DlmError::InvalidSource(format!("{}: property {key}: {e}", locator.ident))),
    }
}

/// Does `raw` (as found in a path, escaped) denote `want` for a key of `ty`?
/// Mirrors how DuckDB turns the path value into the column value
/// (hive_partitioning.cpp TryGetPartitionString / GetValue).
fn path_value_matches(raw: &str, want: &Value, ty: &DataType) -> bool {
    let is_null = raw == HIVE_DEFAULT_PARTITION
        || (*ty != DataType::String && (raw.eq_ignore_ascii_case("NULL") || raw.is_empty()));
    if want.is_null() || is_null {
        return want.is_null() && is_null;
    }
    let s = unescape(raw);
    match (want, typed_value(&s, ty)) {
        (want, Ok(got)) => *want == got,
        _ => false,
    }
}

/// Check a partition location against DuckDB's path parser.
fn check_layout(location: &ObjectUrl, keys: &[(String, DataType)], values: &[Value]) -> (Option<String>, Vec<String>) {
    let parsed = parse_hive_path(location.as_dir().as_str());
    let mut spellings = vec![];
    for ((key, ty), want) in keys.iter().zip(values) {
        let found = parsed
            .get_key_value(key.as_str())
            .or_else(|| parsed.iter().find(|(k, _)| k.eq_ignore_ascii_case(key)));
        let Some((spelled, raw)) = found else {
            return (
                Some(format!("location {location} has no {key}=<value> directory")),
                vec![],
            );
        };
        if !path_value_matches(raw, want, ty) {
            return (
                Some(format!(
                    "location {location} says {spelled}={raw} but the catalog value is {want:?}"
                )),
                vec![],
            );
        }
        spellings.push(spelled.clone());
    }
    (None, spellings)
}

impl HiveReader {
    pub fn new(storage: Arc<Storage>) -> Self {
        HiveReader {
            storage,
            known_ids: BTreeMap::new(),
            concurrency: 32,
        }
    }

    /// Field ids already given to dotted column paths (from the ledger), so
    /// a re-plan keeps them.
    pub fn with_known_field_ids(mut self, known: BTreeMap<String, FieldId>) -> Self {
        self.known_ids = known;
        self
    }

    /// Listing and footer requests in flight.
    pub fn with_concurrency(mut self, n: usize) -> Self {
        self.concurrency = n.max(1);
        self
    }

    /// Load the latest state and keep the footers that were read.
    pub async fn load_with_footers(&self, locator: &TableLocator, _opts: &LoadOptions) -> Result<HiveLoad> {
        if locator.format != SourceFormat::Hive {
            return Err(DlmError::Config(format!(
                "the Hive reader was given a {} table ({})",
                locator.format, locator.ident
            )));
        }
        let cols = parse_cols(locator, props::COLUMNS)?;
        let keys = parse_cols(locator, props::PARTITION_KEYS)?;
        let p = &locator.properties;
        let mut blockers: Vec<Blocker> = vec![];
        let mut excluded: Vec<ExcludedFile> = vec![];
        let mut properties = p.clone();
        let root = locator.location.as_dir();

        let table_format = StorageFormat::from_catalog(
            p.get(props::INPUT_FORMAT).map(String::as_str),
            p.get(props::SERDE).map(String::as_str),
            p.get("classification").map(String::as_str),
        );
        let acid = is_acid(p);
        if acid {
            blockers.push(Blocker::table(
                BlockerKind::HiveAcid,
                format!(
                    "transactional=true (transactional_properties={}): base/delta directories need a rewrite",
                    p.get("transactional_properties")
                        .map(String::as_str)
                        .unwrap_or("default")
                ),
            ));
        }
        let non_parquet_table = !matches!(table_format, StorageFormat::Parquet | StorageFormat::Unknown);
        if non_parquet_table {
            blockers.push(Blocker::table(
                BlockerKind::NonParquetFiles,
                format!("table input format is {}", table_format.name()),
            ));
        }

        // ---- partitions
        let key_types: Option<Vec<(String, DataType)>> = keys.as_ref().map(|k| {
            k.iter()
                .map(|c| (c.name.to_ascii_lowercase(), parse_hive_type(&c.ty)))
                .collect()
        });
        let mut inferred = false;
        let mut parts: Vec<Part>;
        let resolved_keys: Vec<(String, DataType)>;
        if acid || non_parquet_table {
            parts = vec![];
            resolved_keys = key_types.unwrap_or_default();
        } else {
            match (&key_types, &locator.hive_partitions) {
                (Some(k), _) if k.is_empty() => {
                    parts = vec![Part {
                        values: vec![],
                        location: root.clone(),
                        input_format: None,
                        layout_problem: None,
                        path_keys: vec![],
                        files: None,
                    }];
                    resolved_keys = vec![];
                }
                (Some(k), Some(hp)) => {
                    parts = vec![];
                    for (i, h) in hp.iter().enumerate() {
                        if h.values.len() != k.len() {
                            return Err(DlmError::InvalidSource(format!(
                                "{}: partition {i} has {} values for {} keys",
                                locator.ident,
                                h.values.len(),
                                k.len()
                            )));
                        }
                        let mut values = vec![];
                        for (v, (name, ty)) in h.values.iter().zip(k) {
                            values.push(match v {
                                Value::String(s) if *ty != DataType::String => match typed_value(s, ty) {
                                    Ok(v) => v,
                                    Err(e) => {
                                        blockers.push(Blocker::table(
                                            BlockerKind::Other,
                                            format!("partition {}: key {name}: {e}", h.location),
                                        ));
                                        v.clone()
                                    }
                                },
                                other => other.clone(),
                            });
                        }
                        let (problem, path_keys) = check_layout(&h.location, k, &values);
                        parts.push(Part {
                            values,
                            location: h.location.clone(),
                            input_format: h.input_format.clone(),
                            layout_problem: problem,
                            path_keys,
                            files: None,
                        });
                    }
                    resolved_keys = k.clone();
                }
                (None, Some(hp)) if !hp.is_empty() => {
                    return Err(DlmError::InvalidSource(format!(
                        "{}: catalog partitions without partition keys ({})",
                        locator.ident,
                        props::PARTITION_KEYS
                    )));
                }
                (k, _) => {
                    let (ps, rk, ex, bl) = self.infer_partitions(&root, k.as_deref()).await?;
                    inferred = !rk.is_empty();
                    parts = ps;
                    resolved_keys = rk;
                    excluded.extend(ex);
                    blockers.extend(bl);
                }
            }
        }

        // ---- listing
        let to_list: Vec<usize> = (0..parts.len()).filter(|i| parts[*i].files.is_none()).collect();
        let listed = dlm_storage::map_concurrent(to_list.iter().copied(), self.concurrency, |i| {
            let loc = parts[i].location.clone();
            async move { (i, self.list_dir(&loc).await) }
        })
        .await;
        for (i, r) in listed {
            let (files, ex) = r?;
            excluded.extend(ex);
            parts[i].files = Some(files);
        }

        // ---- footers
        let mut seen: HashSet<ObjectUrl> = HashSet::new();
        let mut to_read: Vec<(ObjectUrl, Option<u64>)> = vec![];
        for part in &parts {
            let fmt = part
                .input_format
                .as_deref()
                .map(|f| StorageFormat::from_catalog(Some(f), None, None))
                .unwrap_or(StorageFormat::Unknown);
            if !matches!(fmt, StorageFormat::Parquet | StorageFormat::Unknown) {
                continue;
            }
            for f in part.files.as_deref().unwrap_or(&[]) {
                if !seen.insert(f.url.clone()) {
                    blockers.push(Blocker {
                        kind: BlockerKind::Other,
                        scope: BlockerScope::File(f.url.clone()),
                        detail: format!(
                            "{} is inside more than one partition location (overlapping locations)",
                            f.url
                        ),
                    });
                    continue;
                }
                to_read.push((f.url.clone(), Some(f.size)));
            }
        }
        let mut footers: HashMap<ObjectUrl, FooterInfo> = HashMap::new();
        let mut not_parquet: Vec<(ObjectUrl, String)> = vec![];
        let mut stream = dlm_parquet::footer_stream(&self.storage, to_read, self.concurrency);
        while let Some((url, r)) = stream.next().await {
            match r {
                Ok(f) => {
                    footers.insert(url, f);
                }
                Err(DlmError::InvalidSource(m) | DlmError::Unsupported(m)) => not_parquet.push((url, m)),
                Err(e) => return Err(e),
            }
        }
        drop(stream);

        // ---- schema
        let mut data_fields: Vec<Field> = match &cols {
            Some(c) => schema::catalog_fields(c),
            None => {
                let mut ordered: Vec<&FooterInfo> = vec![];
                for part in &parts {
                    for f in part.files.as_deref().unwrap_or(&[]) {
                        if let Some(ft) = footers.get(&f.url) {
                            ordered.push(ft);
                        }
                    }
                }
                schema::infer_fields(ordered)
            }
        };
        if cols.is_none() {
            data_fields.retain(|f| !resolved_keys.iter().any(|(k, _)| k.eq_ignore_ascii_case(&f.name)));
        }
        let n_data = data_fields.len();
        let mut all: Vec<Field> = data_fields;
        for (k, ty) in &resolved_keys {
            all.push(Field::new(0, k.clone(), ty.clone(), true));
        }
        let mut known = self.known_ids.clone();
        allocate_field_ids(&mut all, &mut known);
        let data_fields = &all[..n_data];
        let part_ids: Vec<FieldId> = all[n_data..].iter().map(|f| f.id).collect();
        let spec = PartitionSpec {
            id: SpecId(0),
            fields: resolved_keys
                .iter()
                .zip(&part_ids)
                .enumerate()
                .map(|(i, ((k, _), id))| PartitionField {
                    source_field: *id,
                    partition_field_id: 1000 + i as i64,
                    name: k.clone(),
                    transform: Transform::Identity,
                })
                .collect(),
        };
        if cols.is_none() || inferred {
            let what = match (cols.is_none(), inferred) {
                (true, true) => "schema from Parquet footers and partitions from k=v directories",
                (true, false) => "schema from Parquet footers",
                _ => "partitions from k=v directories",
            };
            blockers.push(Blocker::table(
                BlockerKind::LostFeature,
                format!("no catalog: {what} were inferred (low confidence; review before cutover)"),
            ));
        }
        if inferred {
            properties.insert(props::PARTITIONS_INFERRED.into(), "true".into());
        }

        // ---- files
        let not_parquet_map: HashMap<&ObjectUrl, &String> = not_parquet.iter().map(|(u, m)| (u, m)).collect();
        let mut files: Vec<DataFile> = vec![];
        let mut emitted: HashSet<ObjectUrl> = HashSet::new();
        for part in &parts {
            let part_fmt = part
                .input_format
                .as_deref()
                .map(|f| StorageFormat::from_catalog(Some(f), None, None))
                .unwrap_or(StorageFormat::Unknown);
            let part_files = part.files.as_deref().unwrap_or(&[]);
            if let Some(problem) = &part.layout_problem {
                if !part_files.is_empty() {
                    blockers.push(Blocker::table(
                        BlockerKind::NonHivePartitionLayout,
                        format!(
                            "{problem}; DuckLake reads partition values only from k=v paths, so this partition \
                             needs a rewrite until upstream fix #1"
                        ),
                    ));
                }
            }
            if !matches!(part_fmt, StorageFormat::Parquet | StorageFormat::Unknown) && !part_files.is_empty() {
                blockers.push(Blocker::table(
                    BlockerKind::NonParquetFiles,
                    format!(
                        "partition {} is {} ({} files)",
                        part.location,
                        part_fmt.name(),
                        part_files.len()
                    ),
                ));
            }
            for f in part_files {
                if !emitted.insert(f.url.clone()) {
                    continue;
                }
                let mut df = DataFile {
                    key: f.url.clone(),
                    format: FileFormat::Parquet,
                    size: f.size,
                    record_count: 0,
                    spec: SpecId(0),
                    partition: part.values.clone(),
                    binding: ColumnBinding::NeedsRewrite(RewriteReason::Other("unset".into())),
                    writer_schema: Some(SchemaId(0)),
                    stats: None,
                    etag: f.etag.clone(),
                    sequence_number: None,
                };
                match part_fmt {
                    StorageFormat::Parquet | StorageFormat::Unknown => {}
                    other => {
                        df.format = match other {
                            StorageFormat::Orc => FileFormat::Orc,
                            StorageFormat::Avro => FileFormat::Avro,
                            _ => FileFormat::Other,
                        };
                        df.binding = ColumnBinding::NeedsRewrite(RewriteReason::NonParquet(other.name().into()));
                        files.push(df);
                        continue;
                    }
                }
                if let Some(m) = not_parquet_map.get(&f.url) {
                    df.format = FileFormat::Other;
                    df.binding = ColumnBinding::NeedsRewrite(RewriteReason::NonParquet((*m).clone()));
                    blockers.push(Blocker {
                        kind: BlockerKind::NonParquetFiles,
                        scope: BlockerScope::File(f.url.clone()),
                        detail: format!("{} is not a readable Parquet file: {m}", f.url),
                    });
                    files.push(df);
                    continue;
                }
                let Some(footer) = footers.get(&f.url) else { continue };
                df.record_count = footer.num_rows;
                df.stats = schema::file_stats(data_fields, footer);
                let drift = schema::drift(data_fields, footer);
                df.binding = if part.layout_problem.is_some() {
                    ColumnBinding::NeedsRewrite(RewriteReason::NonHivePartitionLayout)
                } else if !drift.is_empty() {
                    let d = drift.join("; ");
                    blockers.push(Blocker {
                        kind: BlockerKind::TypeDrift,
                        scope: BlockerScope::File(f.url.clone()),
                        detail: format!("{}: {d}", f.url),
                    });
                    ColumnBinding::NeedsRewrite(RewriteReason::TypeDrift(d))
                } else {
                    let pk: Vec<(FieldId, String)> = part_ids
                        .iter()
                        .zip(&part.path_keys)
                        .map(|(id, k)| (*id, k.clone()))
                        .collect();
                    ColumnBinding::ByName(schema::name_map(data_fields, &pk, footer))
                };
                files.push(df);
            }
        }

        excluded.sort_by(|a, b| a.url.cmp(&b.url));
        excluded.dedup();
        properties.insert(
            props::EXCLUDED_FILES.into(),
            serde_json::to_string(
                &excluded
                    .iter()
                    .map(|e| json!({"url": e.url.as_str(), "reason": e.reason}))
                    .collect::<Vec<_>>(),
            )?,
        );

        let schema = Schema {
            id: SchemaId(0),
            fields: all.clone(),
            id_source: FieldIdSource::Allocated,
        };
        let mut summary = BTreeMap::new();
        summary.insert("dlm.partitions".to_string(), parts.len().to_string());
        summary.insert("dlm.excluded_files".to_string(), excluded.len().to_string());
        let commit = Commit {
            source_id: LATEST_SOURCE_ID.into(),
            parent: None,
            sequence_number: 0,
            committed_at: TimestampMicros::now(),
            timestamp_source: TsSource::MigrationTime,
            schema: SchemaId(0),
            operation: OpKind::LatestState,
            files_added: files,
            files_removed: vec![],
            deletes: vec![],
            summary,
        };
        let table = SourceTable {
            locator: locator.clone(),
            format_version: "hive".into(),
            source_uuid: None,
            current_schema: SchemaId(0),
            schemas: BTreeMap::from([(SchemaId(0), schema)]),
            specs: BTreeMap::from([(SpecId(0), spec)]),
            default_spec: SpecId(0),
            commits: vec![commit],
            refs: vec![dlm_model::table::SourceRef {
                name: "main".into(),
                kind: dlm_model::table::RefKind::Main,
                source_id: LATEST_SOURCE_ID.into(),
                max_ref_age_ms: None,
            }],
            properties,
            fallback_name_map: None,
            blockers,
            dropped_history: vec![],
        };
        Ok(HiveLoad {
            table,
            footers,
            excluded,
        })
    }

    /// List a directory, splitting kept files from excluded ones. A missing
    /// directory is an empty partition (Hive reads it as no rows).
    async fn list_dir(&self, dir: &ObjectUrl) -> Result<(Vec<ObjectMeta>, Vec<ExcludedFile>)> {
        let dir = dir.as_dir();
        let objs = match self.storage.list(&dir).await {
            Ok(o) => o,
            Err(DlmError::Storage(m)) if is_not_found(&m) => vec![],
            Err(e) => return Err(e),
        };
        let mut keep = vec![];
        let mut ex = vec![];
        for o in objs {
            let rel = o.url.relative_to(&dir).unwrap_or(o.url.as_str()).to_string();
            match exclusion_reason(&rel, o.size) {
                Some(r) => ex.push(ExcludedFile {
                    url: o.url.clone(),
                    reason: r.to_string(),
                }),
                None => keep.push(o),
            }
        }
        keep.sort_by(|a, b| a.url.cmp(&b.url));
        Ok((keep, ex))
    }

    /// Partitions from `k=v` directories under the root (catalog-less
    /// tables). Keys come from the catalog when known, else from the first
    /// data file's leading `k=v` directories; types from the catalog, else
    /// inferred from the values.
    async fn infer_partitions(&self, root: &ObjectUrl, keys: Option<&[(String, DataType)]>) -> Result<Inferred> {
        let (files, excluded) = self.list_dir(root).await?;
        let mut blockers = vec![];
        let kv = |s: &str| -> Option<(String, String)> {
            let (k, v) = s.split_once('=')?;
            (!k.is_empty() && !v.contains('=')).then(|| (k.to_string(), v.to_string()))
        };
        let lead = |rel: &str| -> Vec<(String, String)> {
            let segs: Vec<&str> = rel.split('/').collect();
            let dirs = &segs[..segs.len().saturating_sub(1)];
            dirs.iter().map_while(|d| kv(d)).collect()
        };
        let key_names: Vec<String> = match keys {
            Some(k) => k.iter().map(|(n, _)| n.clone()).collect(),
            None => files
                .iter()
                .filter_map(|f| f.url.relative_to(root).map(lead))
                .find(|l| !l.is_empty())
                .map(|l| l.into_iter().map(|(k, _)| k.to_ascii_lowercase()).collect())
                .unwrap_or_default(),
        };
        if key_names.is_empty() {
            let part = Part {
                values: vec![],
                location: root.clone(),
                input_format: None,
                layout_problem: None,
                path_keys: vec![],
                files: Some(files),
            };
            return Ok((vec![part], vec![], excluded, blockers));
        }
        // Group files by their partition directory.
        let mut groups: BTreeMap<String, (KvSegments, Vec<ObjectMeta>)> = BTreeMap::new();
        let mut stray: Vec<ObjectMeta> = vec![];
        let mut excluded = excluded;
        for f in files {
            let rel = f.url.relative_to(root).unwrap_or("").to_string();
            let l = lead(&rel);
            let ok = l.len() >= key_names.len()
                && l.iter()
                    .zip(&key_names)
                    .all(|((k, _), want)| k.eq_ignore_ascii_case(want));
            if !ok {
                // Side files next to the partition directories (manifests,
                // notes) are excluded; anything that may be data blocks.
                let name = rel.rsplit('/').next().unwrap_or("").to_ascii_lowercase();
                let maybe_data = name.ends_with(".parquet") || name.ends_with(".parq") || !name.contains('.');
                if maybe_data {
                    stray.push(f);
                } else {
                    excluded.push(ExcludedFile {
                        url: f.url.clone(),
                        reason: "outside the k=v partition directories".into(),
                    });
                }
                continue;
            }
            let l: Vec<(String, String)> = l.into_iter().take(key_names.len()).collect();
            let dir: String = l.iter().map(|(k, v)| format!("{k}={v}/")).collect();
            groups.entry(dir).or_insert_with(|| (l, vec![])).1.push(f);
        }
        let types: Vec<DataType> = match keys {
            Some(k) => k.iter().map(|(_, t)| t.clone()).collect(),
            None => (0..key_names.len())
                .map(|i| {
                    let vals: Vec<String> = groups.values().map(|(l, _)| unescape(&l[i].1)).collect();
                    parse_hive_type(infer_partition_type(vals.iter().map(String::as_str)))
                })
                .collect(),
        };
        let mut parts = vec![];
        for (dir, (l, files)) in groups {
            let mut values = vec![];
            for ((_, raw), ty) in l.iter().zip(&types) {
                let v = if raw == HIVE_DEFAULT_PARTITION
                    || (*ty != DataType::String && (raw.eq_ignore_ascii_case("NULL") || raw.is_empty()))
                {
                    Value::Null
                } else {
                    match typed_value(&unescape(raw), ty) {
                        Ok(v) => v,
                        Err(e) => {
                            blockers.push(Blocker::table(BlockerKind::Other, format!("{root}{dir}: {e}")));
                            Value::Null
                        }
                    }
                };
                values.push(v);
            }
            let location = root.join(dir.trim_end_matches('/'))?;
            let resolved: Vec<(String, DataType)> = key_names.iter().cloned().zip(types.iter().cloned()).collect();
            let (problem, path_keys) = check_layout(&location, &resolved, &values);
            parts.push(Part {
                values,
                location,
                input_format: None,
                layout_problem: problem,
                path_keys,
                files: Some(files),
            });
        }
        if !stray.is_empty() {
            let n = stray.len();
            let first = stray[0].url.clone();
            blockers.push(Blocker {
                kind: BlockerKind::NonHivePartitionLayout,
                scope: BlockerScope::File(first.clone()),
                detail: format!(
                    "{n} files under {root} are not inside {} directories (first: {first})",
                    key_names
                        .iter()
                        .map(|k| format!("{k}=<v>"))
                        .collect::<Vec<_>>()
                        .join("/")
                ),
            });
        }
        let resolved = key_names.into_iter().zip(types).collect();
        Ok((parts, resolved, excluded, blockers))
    }
}

fn is_not_found(m: &str) -> bool {
    let l = m.to_ascii_lowercase();
    l.contains("not found") || l.contains("no such file") || l.contains("notfound")
}

#[async_trait]
impl SourceReader for HiveReader {
    fn format(&self) -> SourceFormat {
        SourceFormat::Hive
    }

    async fn load(&self, locator: &TableLocator, opts: &LoadOptions) -> Result<SourceTable> {
        Ok(self.load_with_footers(locator, opts).await?.table)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_check_follows_duckdb_path_parsing() {
        let keys = vec![("k".to_string(), DataType::String), ("n".to_string(), DataType::Int32)];
        let loc = |s: &str| ObjectUrl::parse(s).unwrap();
        // Escaped value matches the catalog's unescaped value.
        let (p, sp) = check_layout(
            &loc("s3://b/t/k=a%3Ab/n=1"),
            &keys,
            &[Value::String("a:b".into()), Value::Int(1)],
        );
        assert_eq!(p, None);
        assert_eq!(sp, vec!["k", "n"]);
        // Key spelled in another case: found, spelling kept for is_partition.
        let (p, sp) = check_layout(
            &loc("s3://b/t/K=x/N=1"),
            &keys,
            &[Value::String("x".into()), Value::Int(1)],
        );
        assert_eq!(p, None);
        assert_eq!(sp, vec!["K", "N"]);
        // NULLs: default partition, and "NULL"/"" for non-string keys only.
        let (p, _) = check_layout(
            &loc("s3://b/t/k=__HIVE_DEFAULT_PARTITION__/n="),
            &keys,
            &[Value::Null, Value::Null],
        );
        assert_eq!(p, None);
        let (p, _) = check_layout(&loc("s3://b/t/k=NULL/n=1"), &keys, &[Value::Null, Value::Int(1)]);
        assert!(p.is_some(), "'NULL' is a string value for a string key");
        // First occurrence wins: a k=v segment in the table root shadows.
        let (p, _) = check_layout(
            &loc("s3://b/k=root/t/k=x/n=1"),
            &keys,
            &[Value::String("x".into()), Value::Int(1)],
        );
        assert!(p.unwrap().contains("k=root"));
        // Typed comparison: n=01 is 1.
        let (p, _) = check_layout(
            &loc("s3://b/t/k=x/n=01"),
            &keys,
            &[Value::String("x".into()), Value::Int(1)],
        );
        assert_eq!(p, None);
    }
}
