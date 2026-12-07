//! The one trait every source reader implements, and its options.
//!
//! A reader never lists a directory to decide what's live (Hive is the only
//! exception, and only inside catalog-registered partition locations). It
//! produces a [`SourceTable`] and nothing else: only the planner decides what
//! becomes a DuckLake snapshot.

use crate::Result;
use crate::ids::TimestampMicros;
use crate::table::{Commit, SourceFormat, SourceTable, TableLocator};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::str::FromStr;

/// How much history to load. `Latest` is the default and yields one
/// synthetic [`crate::table::OpKind::LatestState`] commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case", tag = "kind", content = "arg")]
pub enum HistoryPolicy {
    #[default]
    Latest,
    /// Commits at or after this time (the first kept commit is squashed into
    /// a base state).
    Since(TimestampMicros),
    /// The last n commits on the main lineage.
    Last(u32),
    /// Every replayable commit on the main lineage.
    Full,
    /// Commits merged into windows of this many microseconds.
    Squash(i64),
}

impl FromStr for HistoryPolicy {
    type Err = String;
    /// `latest`, `full`, `last:<n>`, `since:<unix-micros>`, `squash:<n>{s,m,h,d}`.
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        let (k, arg) = s.split_once(':').map(|(k, a)| (k, Some(a))).unwrap_or((s, None));
        match (k, arg) {
            ("latest", None) => Ok(HistoryPolicy::Latest),
            ("full", None) => Ok(HistoryPolicy::Full),
            ("last", Some(n)) => n.parse().map(HistoryPolicy::Last).map_err(|e| format!("last:<n>: {e}")),
            ("since", Some(t)) => t
                .parse()
                .map(|v| HistoryPolicy::Since(TimestampMicros(v)))
                .map_err(|e| format!("since:<unix-micros>: {e}")),
            ("squash", Some(d)) => {
                let (num, unit) = d.split_at(d.len().saturating_sub(1));
                let n: i64 = num.parse().map_err(|e| format!("squash:<n><s|m|h|d>: {e}"))?;
                let mult = match unit {
                    "s" => 1_000_000,
                    "m" => 60_000_000,
                    "h" => 3_600_000_000,
                    "d" => 86_400_000_000,
                    _ => return Err("squash:<n><s|m|h|d>".into()),
                };
                Ok(HistoryPolicy::Squash(n * mult))
            }
            _ => Err(format!(
                "unknown history policy '{s}' (latest, full, last:<n>, since:<micros>, squash:<n><unit>)"
            )),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoadOptions {
    pub history: HistoryPolicy,
    /// HEAD every data and delete file and fill `DataFile::etag`. Costs one
    /// request per file; on by default for plans that will be applied.
    pub check_files: bool,
    /// Time zone for legacy Delta/Hive partition timestamp strings without an
    /// offset. IANA name; default UTC.
    pub partition_time_zone: String,
}

impl Default for LoadOptions {
    fn default() -> Self {
        LoadOptions {
            history: HistoryPolicy::Latest,
            check_files: false,
            partition_time_zone: "UTC".into(),
        }
    }
}

/// Whether incremental sync can continue from a watermark (XTable's
/// isIncrementalSyncSafeFrom).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "reason")]
pub enum SafeFrom {
    Safe,
    /// History needed to continue is gone; a full re-import is required.
    Unsafe(String),
}

#[async_trait]
pub trait SourceReader: Send + Sync {
    fn format(&self) -> SourceFormat;

    /// Load the table's lineage within `opts.history`.
    async fn load(&self, locator: &TableLocator, opts: &LoadOptions) -> Result<SourceTable>;

    /// Commits after `watermark` (a source id) on the main lineage. Milestone 5.
    async fn load_since(&self, _locator: &TableLocator, _watermark: &str, _opts: &LoadOptions) -> Result<Vec<Commit>> {
        Err(crate::DlmError::Unsupported(format!(
            "{} reader: incremental load arrives in milestone 5",
            self.format()
        )))
    }

    /// Whether `load_since(watermark)` is still possible. Milestone 5.
    async fn safe_from(&self, _locator: &TableLocator, _watermark: &str) -> Result<SafeFrom> {
        Ok(SafeFrom::Unsafe("incremental sync arrives in milestone 5".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_policies() {
        assert_eq!("latest".parse::<HistoryPolicy>().unwrap(), HistoryPolicy::Latest);
        assert_eq!("last:5".parse::<HistoryPolicy>().unwrap(), HistoryPolicy::Last(5));
        assert_eq!(
            "squash:2h".parse::<HistoryPolicy>().unwrap(),
            HistoryPolicy::Squash(7_200_000_000)
        );
        assert!("bogus".parse::<HistoryPolicy>().is_err());
    }
}
