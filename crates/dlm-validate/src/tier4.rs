//! Tier 4: time travel (milestone 3). Only the API hook exists: sampled
//! DuckLake snapshots, each compared with the source AS OF the mapped
//! source id using tier 3's queries ([`crate::tier3::LakeTarget::as_of_snapshot`]
//! already reads `AT (VERSION => n)`).

use crate::report::{Tier, TierReport};
use crate::tier3::{LakeTarget, ParityConfig, SourceReader};

/// One historical point: the DuckLake snapshot and a source reader pinned
/// to the source id it was migrated from (e.g. `iceberg_scan` of that
/// snapshot's metadata.json, `delta_scan` at a version).
#[derive(Debug, Clone, PartialEq)]
pub struct TimeTravelPoint {
    pub ducklake_snapshot_id: i64,
    pub source_id: String,
    pub source: SourceReader,
}

/// Not implemented until milestone 3. Returns `NotApplicable` when no
/// history was migrated (no points), and an error report otherwise, so a
/// table with migrated history can't pass validation by omission.
pub async fn check_time_travel(_cfg: &ParityConfig, _lake: &LakeTarget, points: &[TimeTravelPoint]) -> TierReport {
    if points.is_empty() {
        TierReport::not_applicable(Tier::TimeTravel, "latest-state migration: no history to compare")
    } else {
        TierReport::error(
            Tier::TimeTravel,
            "time-travel validation is not implemented until milestone 3",
        )
    }
}
