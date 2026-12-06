//! Format classification: table properties first, then markers on storage.
//!
//! Rules (design: "Per-format readers > Hive", answer 14):
//!
//! * `table_type=ICEBERG` (Glue, HMS with the Iceberg HiveCatalog) → Iceberg,
//!   with `metadata_location` as the metadata pointer.
//! * `spark.sql.sources.provider` = `delta` / `hudi` / `iceberg` → that
//!   reader; `parquet` → Hive; any other provider (orc, avro, csv, json,
//!   text) → rewrite.
//! * Hudi's input formats (`HoodieParquetInputFormat`,
//!   `HoodieParquetRealtimeInputFormat`) → Hudi.
//! * Views → skipped.
//! * `transactional=true` → Hive ACID: rewrite.
//! * Input format / SerDe: Parquet → Hive; ORC, Avro, text, sequence, RC →
//!   rewrite (the Hive reader also reports the blocker).
//! * Markers on storage, when probed: `_delta_log/` → Delta, `.hoodie/` →
//!   Hudi, `metadata/*.metadata.json` → Iceberg. A plain Hive registration
//!   over a Delta directory (Glue crawlers make these) is read as Delta.

use crate::{DiscoveredTable, Route, props};
use dlm_model::Result;
use dlm_model::ids::ObjectUrl;
use dlm_model::table::{SourceFormat, TableLocator};
use dlm_storage::Storage;
use std::collections::BTreeMap;

/// What the catalog says about a table, before classification.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CatalogTableInfo {
    pub table_type: Option<String>,
    pub parameters: BTreeMap<String, String>,
    pub input_format: Option<String>,
    pub serde_library: Option<String>,
    pub serde_parameters: BTreeMap<String, String>,
    pub location: Option<String>,
}

fn param<'a>(p: &'a BTreeMap<String, String>, key: &str) -> Option<&'a str> {
    p.iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v.trim())
}

/// File format implied by a Hive input format, SerDe or Glue `classification`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageFormat {
    Parquet,
    Orc,
    Avro,
    Text,
    Sequence,
    RcFile,
    Unknown,
}

impl StorageFormat {
    pub fn from_catalog(
        input_format: Option<&str>,
        serde: Option<&str>,
        classification: Option<&str>,
    ) -> StorageFormat {
        let probe = |s: &str| {
            let s = s.to_ascii_lowercase();
            if s.contains("parquet") {
                StorageFormat::Parquet
            } else if s.contains("orc") {
                StorageFormat::Orc
            } else if s.contains("avro") {
                StorageFormat::Avro
            } else if s.contains("sequencefile") {
                StorageFormat::Sequence
            } else if s.contains("rcfile") {
                StorageFormat::RcFile
            } else if s.contains("textinputformat")
                || s.contains("lazysimpleserde")
                || s.contains("opencsvserde")
                || s.contains("jsonserde")
                || s.contains("regexserde")
                || s == "csv"
                || s == "json"
                || s == "text"
            {
                StorageFormat::Text
            } else {
                StorageFormat::Unknown
            }
        };
        for s in [input_format, serde, classification].into_iter().flatten() {
            let f = probe(s);
            if f != StorageFormat::Unknown {
                return f;
            }
        }
        StorageFormat::Unknown
    }

    pub fn name(self) -> &'static str {
        match self {
            StorageFormat::Parquet => "parquet",
            StorageFormat::Orc => "orc",
            StorageFormat::Avro => "avro",
            StorageFormat::Text => "text",
            StorageFormat::Sequence => "sequencefile",
            StorageFormat::RcFile => "rcfile",
            StorageFormat::Unknown => "unknown",
        }
    }
}

/// True when the table parameters mark a Hive ACID table.
pub fn is_acid(parameters: &BTreeMap<String, String>) -> bool {
    param(parameters, "transactional").is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

/// Classify from catalog information only. Returns the format to read with
/// and the route; `metadata_location` for Iceberg tables.
pub fn classify_info(info: &CatalogTableInfo) -> (SourceFormat, Route, Option<String>) {
    let p = &info.parameters;
    let table_type = param(p, "table_type").unwrap_or("");
    if table_type.eq_ignore_ascii_case("iceberg") {
        let ml = param(p, "metadata_location").map(str::to_string);
        return (SourceFormat::Iceberg, Route::Read, ml);
    }
    if let Some(tt) = &info.table_type {
        let tt = tt.to_ascii_uppercase();
        if tt.contains("VIEW") {
            return (SourceFormat::Hive, Route::Skip(format!("{tt} is a view")), None);
        }
    }
    if let Some(provider) = param(p, "spark.sql.sources.provider") {
        match provider.to_ascii_lowercase().as_str() {
            "delta" => return (SourceFormat::Delta, Route::Read, None),
            "hudi" | "org.apache.hudi" => return (SourceFormat::Hudi, Route::Read, None),
            "iceberg" => {
                let ml = param(p, "metadata_location").map(str::to_string);
                return (SourceFormat::Iceberg, Route::Read, ml);
            }
            "parquet" | "org.apache.spark.sql.parquet" | "org.apache.spark.sql.execution.datasources.parquet" => {}
            other if other.contains("parquet") => {}
            other => {
                return (
                    SourceFormat::Hive,
                    Route::Rewrite(format!("Spark data source table with provider '{other}'")),
                    None,
                );
            }
        }
    }
    let input = info.input_format.as_deref().unwrap_or("");
    if input.contains("Hoodie") || input.to_ascii_lowercase().contains("hudi") {
        return (SourceFormat::Hudi, Route::Read, None);
    }
    if is_acid(p) {
        let props = param(p, "transactional_properties").unwrap_or("default");
        return (
            SourceFormat::Hive,
            Route::Rewrite(format!("Hive ACID table (transactional_properties={props})")),
            None,
        );
    }
    let fmt = StorageFormat::from_catalog(
        info.input_format.as_deref(),
        info.serde_library.as_deref(),
        param(p, "classification"),
    );
    match fmt {
        StorageFormat::Parquet => (SourceFormat::Hive, Route::Read, None),
        StorageFormat::Unknown if info.input_format.is_none() && info.serde_library.is_none() => {
            // No storage descriptor details (some Spark datasource tables):
            // leave it to the markers / reader.
            (SourceFormat::Hive, Route::Read, None)
        }
        other => (
            SourceFormat::Hive,
            Route::Rewrite(format!("{} files (input format {input})", other.name())),
            None,
        ),
    }
}

/// The table root for a catalog table: the storage descriptor location, or
/// the SerDe `path` parameter Spark uses for datasource tables (whose
/// descriptor location is a `__PLACEHOLDER__`).
pub fn table_location(info: &CatalogTableInfo) -> Option<String> {
    let loc = info
        .location
        .as_deref()
        .filter(|l| !l.is_empty() && !l.contains("__PLACEHOLDER__"));
    loc.map(str::to_string)
        .or_else(|| param(&info.serde_parameters, "path").map(str::to_string))
}

/// What the markers under a table root say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkerHit {
    pub format: SourceFormat,
    /// Newest Iceberg `metadata/*.metadata.json`.
    pub metadata_location: Option<ObjectUrl>,
}

/// Classify by the relative paths of objects under a table root.
pub fn classify_markers<'a>(root: &ObjectUrl, rel_paths: impl IntoIterator<Item = &'a str>) -> Option<MarkerHit> {
    let mut delta = false;
    let mut hudi = false;
    let mut iceberg_meta: Vec<&str> = vec![];
    for p in rel_paths {
        if p.starts_with("_delta_log/") {
            delta = true;
        } else if p.starts_with(".hoodie/") || p == ".hoodie" {
            hudi = true;
        } else if let Some(name) = p.strip_prefix("metadata/") {
            if !name.contains('/') && name.ends_with(".metadata.json") {
                iceberg_meta.push(p);
            }
        }
    }
    if delta {
        return Some(MarkerHit {
            format: SourceFormat::Delta,
            metadata_location: None,
        });
    }
    if hudi {
        return Some(MarkerHit {
            format: SourceFormat::Hudi,
            metadata_location: None,
        });
    }
    if !iceberg_meta.is_empty() {
        let newest = iceberg_meta
            .iter()
            .max_by_key(|p| (iceberg_metadata_version(p), p.to_string()))
            .copied();
        return Some(MarkerHit {
            format: SourceFormat::Iceberg,
            metadata_location: newest.and_then(|p| root.join(p).ok()),
        });
    }
    None
}

/// Version number of `metadata/v3.metadata.json` or
/// `metadata/00003-<uuid>.metadata.json` (Iceberg HadoopTableOperations and
/// BaseMetastoreTableOperations naming).
pub fn iceberg_metadata_version(path: &str) -> i64 {
    let name = path.rsplit('/').next().unwrap_or(path);
    let stem = name.trim_end_matches(".metadata.json").trim_end_matches(".gz");
    let digits: String = stem
        .trim_start_matches('v')
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().unwrap_or(-1)
}

/// Probe a table root's markers with three small listings.
pub async fn probe_markers(storage: &Storage, root: &ObjectUrl) -> Result<Option<MarkerHit>> {
    let mut rels: Vec<String> = vec![];
    for sub in ["_delta_log", ".hoodie", "metadata"] {
        let dir = root.join(sub)?;
        // A missing prefix lists empty on object stores; a missing local
        // directory errors. Either means "no marker".
        if let Ok(objs) = storage.list(&dir).await {
            for o in objs.into_iter().take(10_000) {
                if let Some(r) = o.url.relative_to(&root.as_dir()) {
                    rels.push(r.to_string());
                }
            }
        }
    }
    Ok(classify_markers(root, rels.iter().map(String::as_str)))
}

/// Build a discovered table from catalog information, Hive columns and
/// partition keys. The storage probe, when given, overrides a plain Hive
/// classification with the markers found under the root.
pub async fn discovered_from_catalog(
    ident: dlm_model::ids::TableIdent,
    info: &CatalogTableInfo,
    columns: &[crate::hive_types::HiveColumn],
    partition_keys: &[crate::hive_types::HiveColumn],
    discovered_by: &str,
    probe: Option<&Storage>,
) -> Result<DiscoveredTable> {
    let (mut format, mut route, mut metadata) = classify_info(info);
    let mut notes = vec![];
    let Some(location) = table_location(info) else {
        return Ok(DiscoveredTable {
            locator: TableLocator::new(ident, format, ObjectUrl::parse("file:///")?),
            route: Route::Skip("the catalog gives no location".into()),
            notes,
        });
    };
    let location = ObjectUrl::parse(&location)?;
    if let (Some(storage), SourceFormat::Hive, Route::Read) = (probe, format, &route) {
        if let Some(hit) = probe_markers(storage, &location).await? {
            notes.push(format!(
                "registered as a Hive table but the location holds {} markers; reading it as {}",
                hit.format, hit.format
            ));
            format = hit.format;
            route = Route::Read;
            metadata = hit.metadata_location.map(|m| m.to_string());
        }
    }
    let mut locator = TableLocator::new(ident, format, location.clone());
    if let Some(m) = metadata {
        locator.metadata_location = Some(location.join(&m)?);
    }
    locator.properties = info.parameters.clone();
    locator
        .properties
        .insert(props::DISCOVERED_BY.into(), discovered_by.to_string());
    if format == SourceFormat::Hive {
        locator
            .properties
            .insert(props::COLUMNS.into(), serde_json::to_string(columns)?);
        locator
            .properties
            .insert(props::PARTITION_KEYS.into(), serde_json::to_string(partition_keys)?);
        if let Some(i) = &info.input_format {
            locator.properties.insert(props::INPUT_FORMAT.into(), i.clone());
        }
        if let Some(s) = &info.serde_library {
            locator.properties.insert(props::SERDE.into(), s.clone());
        }
    }
    if let Some(t) = &info.table_type {
        locator.properties.insert(props::TABLE_TYPE.into(), t.clone());
    }
    Ok(DiscoveredTable { locator, route, notes })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(params: &[(&str, &str)], input: Option<&str>) -> CatalogTableInfo {
        CatalogTableInfo {
            table_type: Some("EXTERNAL_TABLE".into()),
            parameters: params.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            input_format: input.map(str::to_string),
            serde_library: None,
            serde_parameters: BTreeMap::new(),
            location: Some("s3://b/t".into()),
        }
    }

    const PARQUET_IN: &str = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat";

    #[test]
    fn by_properties() {
        let (f, r, m) = classify_info(&info(
            &[
                ("table_type", "ICEBERG"),
                ("metadata_location", "s3://b/t/metadata/1.metadata.json"),
            ],
            None,
        ));
        assert_eq!((f, r), (SourceFormat::Iceberg, Route::Read));
        assert!(m.is_some());
        let (f, _, _) = classify_info(&info(&[("spark.sql.sources.provider", "DELTA")], None));
        assert_eq!(f, SourceFormat::Delta);
        let (f, _, _) = classify_info(&info(&[("spark.sql.sources.provider", "hudi")], None));
        assert_eq!(f, SourceFormat::Hudi);
        let (f, _, _) = classify_info(&info(&[], Some("org.apache.hudi.hadoop.HoodieParquetInputFormat")));
        assert_eq!(f, SourceFormat::Hudi);
        let (f, r, _) = classify_info(&info(&[], Some(PARQUET_IN)));
        assert_eq!((f, r), (SourceFormat::Hive, Route::Read));
        let (f, r, _) = classify_info(&info(&[("transactional", "TRUE")], Some(PARQUET_IN)));
        assert_eq!(f, SourceFormat::Hive);
        assert!(matches!(r, Route::Rewrite(ref s) if s.contains("ACID")));
        let (_, r, _) = classify_info(&info(&[], Some("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat")));
        assert!(matches!(r, Route::Rewrite(ref s) if s.contains("orc")));
        let (_, r, _) = classify_info(&info(&[], Some("org.apache.hadoop.mapred.TextInputFormat")));
        assert!(matches!(r, Route::Rewrite(ref s) if s.contains("text")));
        let (_, r, _) = classify_info(&info(&[("spark.sql.sources.provider", "csv")], None));
        assert!(matches!(r, Route::Rewrite(_)));
        let mut v = info(&[], None);
        v.table_type = Some("VIRTUAL_VIEW".into());
        assert!(matches!(classify_info(&v).1, Route::Skip(_)));
    }

    #[test]
    fn spark_datasource_location() {
        let mut i = info(&[], None);
        i.location = Some("s3://b/db/t-__PLACEHOLDER__".into());
        i.serde_parameters.insert("path".into(), "s3a://b/real".into());
        assert_eq!(table_location(&i).as_deref(), Some("s3a://b/real"));
    }

    #[test]
    fn markers() {
        let root = ObjectUrl::parse("s3://b/t").unwrap();
        let hit = classify_markers(&root, ["_delta_log/00000.json", "part-0.parquet"]).unwrap();
        assert_eq!(hit.format, SourceFormat::Delta);
        let hit = classify_markers(
            &root,
            [
                "metadata/v2.metadata.json",
                "metadata/v10.metadata.json",
                "metadata/snap-1.avro",
                "data/x.parquet",
            ],
        )
        .unwrap();
        assert_eq!(hit.format, SourceFormat::Iceberg);
        assert_eq!(
            hit.metadata_location.unwrap().as_str(),
            "s3://b/t/metadata/v10.metadata.json"
        );
        assert_eq!(iceberg_metadata_version("metadata/00012-abc.metadata.json"), 12);
        assert!(classify_markers(&root, ["p=1/x.parquet"]).is_none());
        assert_eq!(
            classify_markers(&root, [".hoodie/hoodie.properties"]).unwrap().format,
            SourceFormat::Hudi
        );
    }
}
