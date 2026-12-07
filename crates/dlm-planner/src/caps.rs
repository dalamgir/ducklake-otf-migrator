//! Catalog cap enforcement (docs/loadtest/RESULTS.md, "Provisional planner caps").

use dlm_model::caps::CatalogCaps;
use dlm_model::plan::CatalogUsage;
use dlm_model::{DlmError, Result};

/// What the plan adds to the catalog.
#[derive(Debug, Default, Clone)]
pub(crate) struct PlanTotals {
    pub snapshots: u64,
    pub data_files: u64,
    /// `(schema.table, live files)` for each table the plan creates.
    pub live_files_per_table: Vec<(String, u64)>,
    /// Estimated new `ducklake_table_column_stats` rows: one per live leaf
    /// column of each created table.
    pub table_column_stats_rows: u64,
}

pub(crate) fn check_caps(
    caps: &CatalogCaps,
    usage: &CatalogUsage,
    allow_missing_indexes: bool,
    t: &PlanTotals,
) -> Result<()> {
    if caps.require_catalog_indexes && !usage.has_catalog_indexes && !allow_missing_indexes {
        return Err(DlmError::CapExceeded(
            "the catalog database lacks the secondary indexes from docs/loadtest/RESULTS.md \
             (without them every scan plan reads every file row in the catalog); create them or \
             pass allow_missing_indexes"
                .into(),
        ));
    }
    let mut over = Vec::new();
    let mut check = |name: &str, existing: u64, added: u64, cap: u64| {
        let after = existing.saturating_add(added);
        if after > cap {
            over.push(format!(
                "{name}: {existing} existing + {added} planned = {after} > cap {cap}"
            ));
        }
    };
    check("max_snapshots", usage.snapshots, t.snapshots, caps.max_snapshots);
    check(
        "max_data_file_rows",
        usage.data_file_rows,
        t.data_files,
        caps.max_data_file_rows,
    );
    check(
        "max_table_column_stats_rows",
        usage.table_column_stats_rows,
        t.table_column_stats_rows,
        caps.max_table_column_stats_rows,
    );
    for (table, n) in &t.live_files_per_table {
        check(
            &format!("max_live_files_per_table ({table})"),
            0,
            *n,
            caps.max_live_files_per_table,
        );
    }
    if over.is_empty() {
        Ok(())
    } else {
        Err(DlmError::CapExceeded(over.join("; ")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usage() -> CatalogUsage {
        CatalogUsage {
            has_catalog_indexes: true,
            ..Default::default()
        }
    }

    #[test]
    fn within_caps() {
        let t = PlanTotals {
            snapshots: 3,
            data_files: 10,
            live_files_per_table: vec![("a.b".into(), 10)],
            table_column_stats_rows: 5,
        };
        check_caps(&CatalogCaps::default(), &usage(), false, &t).unwrap();
    }

    #[test]
    fn each_cap_reports_numbers() {
        let caps = CatalogCaps {
            max_snapshots: 10,
            max_data_file_rows: 100,
            max_live_files_per_table: 50,
            max_table_column_stats_rows: 20,
            ..Default::default()
        };
        let mut u = usage();
        u.snapshots = 9;
        u.data_file_rows = 60;
        u.table_column_stats_rows = 15;
        let t = PlanTotals {
            snapshots: 2,
            data_files: 41,
            live_files_per_table: vec![("s.big".into(), 51)],
            table_column_stats_rows: 6,
        };
        let e = check_caps(&caps, &u, false, &t).unwrap_err().to_string();
        assert!(e.contains("max_snapshots: 9 existing + 2 planned = 11 > cap 10"), "{e}");
        assert!(
            e.contains("max_data_file_rows: 60 existing + 41 planned = 101 > cap 100"),
            "{e}"
        );
        assert!(
            e.contains("max_table_column_stats_rows: 15 existing + 6 planned = 21 > cap 20"),
            "{e}"
        );
        assert!(
            e.contains("max_live_files_per_table (s.big): 0 existing + 51 planned = 51 > cap 50"),
            "{e}"
        );
    }

    #[test]
    fn missing_indexes() {
        let mut u = usage();
        u.has_catalog_indexes = false;
        let t = PlanTotals::default();
        assert!(matches!(
            check_caps(&CatalogCaps::default(), &u, false, &t),
            Err(DlmError::CapExceeded(_))
        ));
        check_caps(&CatalogCaps::default(), &u, true, &t).unwrap();
        let caps = CatalogCaps {
            require_catalog_indexes: false,
            ..Default::default()
        };
        check_caps(&caps, &u, false, &t).unwrap();
    }
}
