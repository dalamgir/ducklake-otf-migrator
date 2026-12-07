//! Tier 4: time travel. For tables migrated with history, N sampled
//! DuckLake snapshots (always the first and the last) are each read
//! `AT (VERSION => n)` and compared with the source as of the source commit
//! the snapshot was migrated from, using tier 3's metrics (count, null
//! counts, min/max, order-independent checksum).
//!
//! The snapshot -> source id map comes from `commit_extra_info` (the planner
//! writes `{target, source_id, chunk, chunks, ...}` on every migrated
//! snapshot), read with the validator's own catalog connector
//! ([`migrated_snapshots`]), so it survives without the ledger and is not
//! the writer's code.
//!
//! Source readers pinned to a source id ([`SourceReader::AsOf`]):
//! * Iceberg: DuckDB `iceberg_scan(<metadata>, snapshot_from_id => id)`
//!   when the iceberg extension loads, else the reference reader
//!   (`--as-of`, pyiceberg `snapshot_id`).
//! * Delta: the reference reader (`--as-of`, deltalake `version`); our DuckDB
//!   build has no delta extension.

use crate::catalog::{Catalog, quote_str};
use crate::report::{Check, Tier, TierReport};
use crate::tier3::{LakeTarget, ParityConfig, SourceReader, check_parity};
use dlm_model::Result;
use dlm_model::table::SourceFormat;

/// One historical point: the DuckLake snapshot and a source reader pinned
/// to the source id it was migrated from.
#[derive(Debug, Clone, PartialEq)]
pub struct TimeTravelPoint {
    pub ducklake_snapshot_id: i64,
    pub source_id: String,
    pub source: SourceReader,
}

/// A DuckLake snapshot that holds a complete migrated source state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigratedSnapshot {
    pub ducklake_snapshot_id: i64,
    pub source_id: String,
}

/// The migrated snapshots of `schema.table` (DuckLake target name), in
/// snapshot order, one per source state: when a state was imported in
/// several chunks only its last chunk counts (earlier ones are partial), and
/// schema-only snapshots that repeat a source id are skipped.
pub async fn migrated_snapshots(
    catalog_url: &str,
    metadata_schema: Option<&str>,
    schema: &str,
    table: &str,
) -> Result<Vec<MigratedSnapshot>> {
    let cat = Catalog::connect(catalog_url, metadata_schema).await?;
    let target = format!("{schema}.{table}");
    let sql = format!(
        "SELECT snapshot_id, commit_extra_info FROM {} WHERE commit_extra_info LIKE {} ORDER BY snapshot_id",
        cat.t("ducklake_snapshot_changes"),
        quote_str(&format!("%{target}%"))
    );
    let mut out: Vec<MigratedSnapshot> = Vec::new();
    for r in cat.query(&sql).await? {
        let (Some(id), Some(info)) = (r[0].as_deref().and_then(|s| s.parse::<i64>().ok()), r[1].as_deref()) else {
            continue;
        };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(info) else {
            continue;
        };
        if v.get("target").and_then(|t| t.as_str()) != Some(target.as_str()) {
            continue;
        }
        let Some(source_id) = v.get("source_id").and_then(|s| s.as_str()) else {
            continue;
        };
        let chunk = v.get("chunk").and_then(|c| c.as_u64()).unwrap_or(0);
        let chunks = v.get("chunks").and_then(|c| c.as_u64()).unwrap_or(1);
        if chunk + 1 < chunks || v.get("schema_only").and_then(|b| b.as_bool()) == Some(true) {
            continue;
        }
        out.push(MigratedSnapshot {
            ducklake_snapshot_id: id,
            source_id: source_id.to_string(),
        });
    }
    Ok(out)
}

/// Up to `n` snapshots spread evenly over `all`, always the first and last
/// (`n < 2` still keeps both ends when there are two or more).
pub fn sample_snapshots(all: &[MigratedSnapshot], n: usize) -> Vec<MigratedSnapshot> {
    let len = all.len();
    if len <= n.max(2) {
        return all.to_vec();
    }
    let n = n.max(2);
    let mut idx: Vec<usize> = (0..n).map(|i| i * (len - 1) / (n - 1)).collect();
    idx.dedup();
    idx.into_iter().map(|i| all[i].clone()).collect()
}

/// Points for a source table: each sampled snapshot paired with the source
/// pinned at its source id.
pub fn points_for(
    format: SourceFormat,
    location: &str,
    metadata: Option<&str>,
    snapshots: &[MigratedSnapshot],
) -> Vec<TimeTravelPoint> {
    snapshots
        .iter()
        .map(|s| TimeTravelPoint {
            ducklake_snapshot_id: s.ducklake_snapshot_id,
            source_id: s.source_id.clone(),
            source: SourceReader::AsOf {
                format,
                location: location.to_string(),
                metadata: metadata.map(str::to_string),
                source_id: s.source_id.clone(),
            },
        })
        .collect()
}

/// Run tier 3 at every point. Returns `NotApplicable` without points (a
/// latest-state migration). Each point's parity result is kept, its reader
/// named `<reader>@<source id> (VERSION <n>)`; the tier passes only if every
/// point does.
pub async fn check_time_travel(cfg: &ParityConfig, lake: &LakeTarget, points: &[TimeTravelPoint]) -> TierReport {
    if points.is_empty() {
        return TierReport::not_applicable(Tier::TimeTravel, "latest-state migration: no history to compare");
    }
    let mut checks = Vec::new();
    let mut parity = Vec::new();
    for p in points {
        let at = LakeTarget {
            as_of_snapshot: Some(p.ducklake_snapshot_id),
            ..lake.clone()
        };
        let r = check_parity(cfg, &at, std::slice::from_ref(&p.source)).await;
        let label = format!("source {} = VERSION {}", p.source_id, p.ducklake_snapshot_id);
        if let crate::report::TierStatus::Error(e) = &r.status {
            checks.push(Check::fail(format!("point[{label}]"), e.clone()));
            continue;
        }
        let failed: Vec<String> = r.failed_checks().map(|c| format!("{}: {}", c.name, c.detail)).collect();
        let rows: Vec<String> = r
            .parity
            .iter()
            .flat_map(|pr| pr.partitions.iter().filter_map(|pp| pp.lake_rows.clone()))
            .collect();
        checks.push(Check::from_violations(
            format!("point[{label}]"),
            format!("{} row(s) match", rows.join("+")),
            failed,
        ));
        parity.extend(r.parity.into_iter().map(|mut pr| {
            pr.reader = format!("{}@{} (VERSION {})", pr.reader, p.source_id, p.ducklake_snapshot_id);
            pr
        }));
    }
    let mut r = TierReport::from_checks(Tier::TimeTravel, checks);
    r.parity = parity;
    r.recompute();
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snaps(n: usize) -> Vec<MigratedSnapshot> {
        (0..n)
            .map(|i| MigratedSnapshot {
                ducklake_snapshot_id: i as i64 + 1,
                source_id: format!("s{i}"),
            })
            .collect()
    }

    #[test]
    fn sampling_keeps_both_ends() {
        assert_eq!(sample_snapshots(&snaps(3), 5).len(), 3);
        let s = sample_snapshots(&snaps(20), 4);
        let ids: Vec<i64> = s.iter().map(|s| s.ducklake_snapshot_id).collect();
        assert_eq!(ids, vec![1, 7, 13, 20]);
        let s = sample_snapshots(&snaps(20), 1);
        assert_eq!(s.len(), 2);
        assert_eq!(s[1].ducklake_snapshot_id, 20);
        assert!(sample_snapshots(&[], 3).is_empty());
    }

    #[tokio::test]
    async fn no_points_is_not_applicable() {
        let cfg = ParityConfig::new(crate::duckdb::DuckDbCli::new("/nonexistent"));
        let lake = LakeTarget {
            catalog: "sqlite:/x".into(),
            data_path: None,
            metadata_schema: None,
            schema: "main".into(),
            table: "t".into(),
            as_of_snapshot: None,
        };
        let r = check_time_travel(&cfg, &lake, &[]).await;
        assert!(r.acceptable());
    }
}
