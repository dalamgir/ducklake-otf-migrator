//! Resumability: which batches of a table are committed.
//!
//! Two sources of truth, unioned on every run:
//! 1. A [`ProgressStore`] (a JSON file per table by default; `dlm-ledger`
//!    can implement the trait to keep it in the catalog database).
//! 2. The DuckLake catalog itself: every rewrite snapshot carries
//!    `commit_extra_info.rewrite = {table_uuid, phase, batch, ...}`, so a
//!    batch whose COMMIT succeeded but whose progress write was lost is still
//!    seen as done ([`catalog_progress`]).

use crate::batch::BatchLimits;
use async_trait::async_trait;
use dlm_model::ids::TimestampMicros;
use dlm_model::{DlmError, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RewriteProgress {
    pub table_uuid: uuid::Uuid,
    /// `schema.table` in DuckLake.
    pub target: String,
    /// The limits the batches were cut with; a resumed run reuses them so
    /// batch keys stay the same.
    pub limits: BatchLimits,
    pub created: bool,
    pub done_batches: BTreeSet<String>,
    pub complete: bool,
    pub updated_at: TimestampMicros,
}

impl RewriteProgress {
    pub fn new(table_uuid: uuid::Uuid, target: String, limits: BatchLimits) -> Self {
        RewriteProgress {
            table_uuid,
            target,
            limits,
            created: false,
            done_batches: BTreeSet::new(),
            complete: false,
            updated_at: TimestampMicros::now(),
        }
    }
}

/// Where per-table rewrite progress is kept. Implemented by a JSON file
/// store here and meant to be implemented by `dlm-ledger`.
#[async_trait]
pub trait ProgressStore: Send + Sync + std::fmt::Debug {
    async fn load(&self, table_uuid: uuid::Uuid) -> Result<Option<RewriteProgress>>;
    async fn save(&self, progress: &RewriteProgress) -> Result<()>;
}

/// `<dir>/<table_uuid>.json`, replaced atomically (write + rename).
#[derive(Debug, Clone)]
pub struct JsonFileProgress {
    pub dir: PathBuf,
}

impl JsonFileProgress {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        JsonFileProgress { dir: dir.into() }
    }

    pub fn path(&self, table_uuid: uuid::Uuid) -> PathBuf {
        self.dir.join(format!("{table_uuid}.json"))
    }
}

#[async_trait]
impl ProgressStore for JsonFileProgress {
    async fn load(&self, table_uuid: uuid::Uuid) -> Result<Option<RewriteProgress>> {
        let p = self.path(table_uuid);
        match tokio::fs::read(&p).await {
            Ok(b) => Ok(Some(serde_json::from_slice(&b)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn save(&self, progress: &RewriteProgress) -> Result<()> {
        tokio::fs::create_dir_all(&self.dir).await?;
        let p = self.path(progress.table_uuid);
        let tmp = p.with_extension("json.tmp");
        tokio::fs::write(&tmp, serde_json::to_vec_pretty(progress)?).await?;
        tokio::fs::rename(&tmp, &p).await?;
        Ok(())
    }
}

/// No local store: rely on the catalog's commit_extra_info alone.
#[derive(Debug, Clone, Default)]
pub struct CatalogOnlyProgress;

#[async_trait]
impl ProgressStore for CatalogOnlyProgress {
    async fn load(&self, _: uuid::Uuid) -> Result<Option<RewriteProgress>> {
        Ok(None)
    }
    async fn save(&self, _: &RewriteProgress) -> Result<()> {
        Ok(())
    }
}

/// What the catalog's snapshots say about one table's rewrite.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CatalogProgress {
    pub created: bool,
    pub limits: Option<BatchLimits>,
    pub done_batches: BTreeSet<String>,
}

/// Fold `commit_extra_info` strings of the catalog's snapshots into the
/// rewrite progress of `table_uuid`. Unparseable or foreign entries are
/// ignored.
pub fn catalog_progress<'a>(
    table_uuid: uuid::Uuid,
    extra_infos: impl IntoIterator<Item = &'a str>,
) -> Result<CatalogProgress> {
    let want = table_uuid.to_string();
    let mut out = CatalogProgress::default();
    for raw in extra_infos {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) else {
            continue;
        };
        let Some(rw) = v.get("rewrite") else { continue };
        if rw.get("table_uuid").and_then(|u| u.as_str()) != Some(want.as_str()) {
            continue;
        }
        match rw.get("phase").and_then(|p| p.as_str()) {
            Some("create") => {
                out.created = true;
                if let Some(l) = rw.get("limits") {
                    out.limits = Some(
                        serde_json::from_value(l.clone())
                            .map_err(|e| DlmError::Catalog(format!("rewrite limits in commit_extra_info: {e}")))?,
                    );
                }
            }
            Some("batch") => {
                if let Some(k) = rw.get("batch").and_then(|b| b.as_str()) {
                    out.done_batches.insert(k.to_string());
                }
            }
            _ => {}
        }
    }
    Ok(out)
}
