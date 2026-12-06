//! `discover`: which source tables to migrate.
//!
//! Milestone 1 takes tables from `--table` flags and the config file's
//! `[[tables]]`. Listing tables from Glue, HMS, Iceberg REST, Unity or a
//! prefix scan is stream dlm-discovery's job: it plugs in through
//! [`Discoverer`], whose output is the same [`TableSpec`] list the flags
//! produce, so nothing downstream changes.

use crate::config::TableSpec;
use anyhow::{Result, anyhow};
use async_trait::async_trait;
use dlm_model::ids::ObjectUrl;
use dlm_model::table::SourceFormat;
use dlm_storage::Storage;

/// A source of tables to migrate (catalog listing, prefix scan, ...).
#[async_trait]
pub trait Discoverer: Send + Sync {
    /// Human-readable name for logs (`glue:eu-west-1`, `prefix:s3://...`).
    fn name(&self) -> String;
    async fn discover(&self, storage: &Storage) -> Result<Vec<TableSpec>>;
}

/// The milestone 1 discoverer: tables given explicitly.
pub struct ExplicitTables(pub Vec<TableSpec>);

#[async_trait]
impl Discoverer for ExplicitTables {
    fn name(&self) -> String {
        "explicit".into()
    }
    async fn discover(&self, _storage: &Storage) -> Result<Vec<TableSpec>> {
        Ok(self.0.clone())
    }
}

async fn has_any(storage: &Storage, prefix: &ObjectUrl, pred: impl Fn(&str) -> bool) -> bool {
    match storage.list(prefix).await {
        Ok(objs) => objs.iter().any(|o| pred(o.url.as_str())),
        Err(_) => false,
    }
}

/// Classify a table root by its markers: `_delta_log/` (Delta),
/// `metadata/*.metadata.json` (Iceberg), `.hoodie/` (Hudi), else Hive.
pub async fn detect_format(storage: &Storage, location: &ObjectUrl) -> Result<SourceFormat> {
    let root = location.as_dir();
    let join = |p: &str| root.join(p).map_err(|e| anyhow!("{e}"));
    if has_any(storage, &join("_delta_log/")?, |u| {
        u.ends_with(".json") || u.ends_with(".checkpoint.parquet")
    })
    .await
    {
        return Ok(SourceFormat::Delta);
    }
    if has_any(storage, &join("metadata/")?, |u| {
        u.ends_with(".metadata.json") || u.ends_with(".metadata.json.gz") || u.ends_with("version-hint.text")
    })
    .await
    {
        return Ok(SourceFormat::Iceberg);
    }
    if has_any(storage, &join(".hoodie/")?, |u| u.ends_with("hoodie.properties")).await {
        return Ok(SourceFormat::Hudi);
    }
    Ok(SourceFormat::Hive)
}

/// Fill in `auto` formats.
pub async fn resolve_formats(storage: &Storage, tables: &mut [TableSpec]) -> Result<()> {
    for t in tables.iter_mut() {
        let f = match t.format {
            Some(f) => f,
            None => {
                let f = detect_format(storage, &t.locator.location).await?;
                tracing::info!(table = %t.source_name(), format = %f, "detected format");
                f
            }
        };
        t.format = Some(f);
        t.locator.format = f;
    }
    Ok(())
}
