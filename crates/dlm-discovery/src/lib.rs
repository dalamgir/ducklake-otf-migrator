//! Lists tables from Glue, HMS, Iceberg REST, Unity or a prefix scan, and
//! sorts each into Iceberg, Delta, Hudi or Hive by its markers.
//!
//! ```text
//! let glue = GlueCatalog::from_env(Some("eu-west-1".into()), None).await;
//! let report = discover_all(&glue, &DiscoverOptions::default()).await?;
//! for t in report.tables { /* t.locator -> the reader for t.locator.format */ }
//! ```
//!
//! Every implementation of [`Catalog`] returns [`DiscoveredTable`]s: a
//! [`TableLocator`] ready for a reader plus a [`Route`] (read metadata-only,
//! route to rewrite, or skip) and notes. Catalogs come first (design answer
//! 14); [`prefix::PrefixScan`] is for catalog-less lakes only.
//!
//! Hive tables carry their catalog schema in the locator's properties, under
//! the keys in [`props`]: the Hive reader turns those into a schema with
//! allocated field ids. Partitions go into `TableLocator::hive_partitions`,
//! typed by the partition keys' Hive types ([`hive_types`]).
//!
//! Grants are exported as an ACL report ([`acl`]) where the API exposes them
//! (Lake Formation, Unity). They are never migrated.

pub mod acl;
pub mod classify;
pub mod glue;
pub mod hive_types;
pub mod hms;
pub mod iceberg_rest;
pub mod prefix;
pub mod unity;

use async_trait::async_trait;
use dlm_model::Result;
use dlm_model::ids::ObjectUrl;
use dlm_model::table::{HivePartition, TableLocator};
use dlm_model::value::Value;
use serde::{Deserialize, Serialize};

pub use acl::{Grant, render_acl_csv, render_acl_markdown};
pub use classify::{CatalogTableInfo, StorageFormat, classify_info, classify_markers};
pub use hive_types::{HIVE_DEFAULT_PARTITION, HiveColumn, parse_hive_type, typed_partition_value};

/// Locator property keys written by discovery and read by the Hive reader.
pub mod props {
    /// JSON array of [`crate::HiveColumn`]: the data columns, in order.
    pub const COLUMNS: &str = "dlm.hive.columns";
    /// JSON array of [`crate::HiveColumn`]: the partition keys, in order.
    pub const PARTITION_KEYS: &str = "dlm.hive.partition_keys";
    /// The table's Hive input format class.
    pub const INPUT_FORMAT: &str = "dlm.hive.input_format";
    /// The table's SerDe library class.
    pub const SERDE: &str = "dlm.hive.serde";
    /// Catalog table type (EXTERNAL_TABLE, MANAGED_TABLE, ...).
    pub const TABLE_TYPE: &str = "dlm.hive.table_type";
    /// Which catalog found the table (glue, hms, iceberg-rest, unity, prefix-scan).
    pub const DISCOVERED_BY: &str = "dlm.discovered_by";
    /// `true` when partitions were inferred from `k=v` directories rather
    /// than read from a catalog (set by the Hive reader; low confidence).
    pub const PARTITIONS_INFERRED: &str = "dlm.hive.partitions_inferred";
    /// JSON array of objects the Hive reader saw but did not register.
    pub const EXCLUDED_FILES: &str = "dlm.excluded_files";
}

/// What to do with a discovered table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "reason")]
pub enum Route {
    /// Read with the reader for `locator.format`; metadata-only if the
    /// reader finds no blockers.
    Read,
    /// Needs a rewrite through the DuckLake extension (ACID, ORC, text, ...).
    /// `locator.format` is still set (Hive) so the reader can report detail.
    Rewrite(String),
    /// Not a migratable table (views, missing location).
    Skip(String),
}

/// One table found by a catalog.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredTable {
    pub locator: TableLocator,
    pub route: Route,
    /// Classification notes for the report.
    pub notes: Vec<String>,
}

/// A source of tables.
#[async_trait]
pub trait Catalog: Send + Sync {
    /// Short name for reports (`glue`, `hms`, `iceberg-rest`, `unity`, `prefix-scan`).
    fn kind(&self) -> &'static str;

    /// Every namespace (database / schema, multi-level for REST and Unity).
    async fn list_namespaces(&self) -> Result<Vec<Vec<String>>>;

    /// Tables in one namespace, classified, with Hive partitions loaded.
    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<DiscoveredTable>>;

    /// Grants for the ACL report, where the API exposes them.
    async fn grants(&self) -> Result<Vec<Grant>> {
        Ok(vec![])
    }
}

/// Options for [`discover_all`].
#[derive(Debug, Clone, Default)]
pub struct DiscoverOptions {
    /// Only these namespaces (dotted), all when empty.
    pub namespaces: Vec<String>,
    /// Collect grants for the ACL report.
    pub with_grants: bool,
}

/// What a discovery run found.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DiscoveryReport {
    pub catalog: String,
    pub tables: Vec<DiscoveredTable>,
    /// Namespaces that failed to list, with the error.
    pub errors: Vec<(String, String)>,
    pub grants: Vec<Grant>,
}

/// List every table in `catalog`. A namespace that fails to list is
/// recorded in `errors` and the run continues.
pub async fn discover_all(catalog: &dyn Catalog, opts: &DiscoverOptions) -> Result<DiscoveryReport> {
    let mut report = DiscoveryReport {
        catalog: catalog.kind().to_string(),
        ..Default::default()
    };
    let namespaces = catalog.list_namespaces().await?;
    for ns in namespaces {
        let dotted = ns.join(".");
        if !opts.namespaces.is_empty() && !opts.namespaces.contains(&dotted) {
            continue;
        }
        match catalog.list_tables(&ns).await {
            Ok(t) => report.tables.extend(t),
            Err(e) => report.errors.push((dotted, e.to_string())),
        }
    }
    if opts.with_grants {
        report.grants = catalog.grants().await?;
    }
    Ok(report)
}

/// A partition as a catalog returns it: raw string values in key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawPartition {
    pub values: Vec<String>,
    pub location: String,
    pub input_format: Option<String>,
}

/// Type raw partitions by the table's partition keys. A value that doesn't
/// parse as its key's type is kept as a string (the Hive reader retypes and
/// reports it); a partition without a location is dropped with a note.
pub fn typed_partitions(keys: &[HiveColumn], raw: Vec<RawPartition>, notes: &mut Vec<String>) -> Vec<HivePartition> {
    let mut out = Vec::with_capacity(raw.len());
    for p in raw {
        if p.values.len() != keys.len() {
            notes.push(format!(
                "partition {:?} has {} values but the table has {} partition keys; skipped",
                p.values,
                p.values.len(),
                keys.len()
            ));
            continue;
        }
        let Ok(location) = ObjectUrl::parse(&p.location) else {
            notes.push(format!("partition {:?} has no usable location; skipped", p.values));
            continue;
        };
        let values = p
            .values
            .iter()
            .zip(keys)
            .map(|(v, k)| match typed_partition_value(v, &k.ty) {
                Ok(v) => v,
                Err(e) => {
                    notes.push(format!("partition key {}: {e}", k.name));
                    Value::String(v.clone())
                }
            })
            .collect();
        out.push(HivePartition {
            values,
            location,
            input_format: p.input_format,
        });
    }
    out
}
