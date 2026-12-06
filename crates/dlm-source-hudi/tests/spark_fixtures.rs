//! Spark-written Hudi 1.1 tables from `scripts/fixtures/make_spark_fixtures.py --hudi`
//! under `$DLM_FIXTURES/hudi`. Each table's `fixtures.json` holds what Spark
//! itself reads (rows, live base files) and whether the migrator should
//! migrate or refuse it. Skips when the fixtures aren't there.

mod common;

use common::*;
use dlm_model::reader::{HistoryPolicy, LoadOptions};
use dlm_model::schema::FieldIdSource;
use dlm_model::table::{BlockerKind, ColumnBinding};
use std::collections::BTreeSet;
use std::path::PathBuf;

fn hudi_root() -> Option<PathBuf> {
    let root = PathBuf::from(std::env::var("DLM_FIXTURES").ok()?).join("hudi");
    if root.is_dir() {
        Some(root)
    } else {
        eprintln!(
            "{} missing; run make_spark_fixtures.py --hudi. Skipping.",
            root.display()
        );
        None
    }
}

fn meta(dir: &std::path::Path) -> serde_json::Value {
    serde_json::from_str(&std::fs::read_to_string(dir.join("fixtures.json")).unwrap()).unwrap()
}

#[tokio::test]
async fn spark_tables_latest() {
    let Some(root) = hudi_root() else { return };
    let mut seen = 0;
    for e in std::fs::read_dir(&root).unwrap() {
        let dir = e.unwrap().path();
        if !dir.join("fixtures.json").exists() {
            continue;
        }
        seen += 1;
        let m = meta(&dir);
        let name = m["name"].as_str().unwrap().to_string();
        let t = load_dir(&dir, &LoadOptions::default()).await.unwrap();
        assert_eq!(
            t.format_version,
            m["table_version"].as_i64().unwrap().to_string(),
            "{name}"
        );
        let mor_logs = t.blockers.iter().filter(|b| b.kind == BlockerKind::MorLogs).count();
        // hudi-rs's own view (the `hudi` Python package), recorded by the generator.
        let py = &m["hudi_python"];
        assert_eq!(mor_logs as u64, py["with_logs"].as_u64().unwrap(), "{name}");
        let files_added = t.commits[0].files_added.len() as u64;
        assert_eq!(
            files_added + mor_logs as u64,
            py["file_slices"].as_u64().unwrap(),
            "{name}"
        );
        match m["expect"].as_str().unwrap() {
            "refuse" => assert!(mor_logs > 0, "{name}: {:?}", t.blockers),
            _ => {
                assert!(
                    t.blockers.iter().all(|b| b.kind == BlockerKind::LostFeature),
                    "{name}: {:?}",
                    t.blockers
                );
                let files: BTreeSet<String> = t.commits[0]
                    .files_added
                    .iter()
                    .map(|f| f.key.as_str().rsplit('/').next().unwrap().to_string())
                    .collect();
                let want: BTreeSet<String> = m["live_base_files"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_string())
                    .collect();
                assert_eq!(files, want, "{name}");
                assert_eq!(live_rows(&t), m["row_count"].as_u64().unwrap(), "{name}");
                assert_eq!(live_rows(&t), py["rows"].as_u64().unwrap(), "{name}");
            }
        }
    }
    assert!(seen >= 5, "expected the five Spark Hudi tables, found {seen}");
}

#[tokio::test]
async fn schema_rename_binds_old_files_by_their_old_name() {
    let Some(root) = hudi_root() else { return };
    let dir = root.join("schema_rename");
    let t = load_dir(&dir, &LoadOptions::default()).await.unwrap();
    let s = t.schema();
    assert_eq!(s.id_source, FieldIdSource::Native);
    let full = s.top_level("full_name").expect("renamed column");
    assert!(s.top_level("name").is_none());
    assert!(s.top_level("note").is_some());
    // InternalSchema ids (meta columns hold 0..4, `id` is 5) shifted by one.
    assert_eq!(s.top_level("id").unwrap().id.0, 6);
    assert_eq!(full.id.0, 7);
    let mut physical = BTreeSet::new();
    for f in &t.commits[0].files_added {
        let ColumnBinding::ByName(map) = &f.binding else {
            panic!()
        };
        let e = map.entries.iter().find(|e| e.field_id == full.id).unwrap();
        physical.insert(e.source_name.clone());
        assert_ne!(f.writer_schema, None);
    }
    // One file written before the rename, one after.
    assert_eq!(physical, BTreeSet::from(["name".to_string(), "full_name".to_string()]));
    assert!(t.schemas.len() >= 2);
    // History keeps working with per-instant schema versions.
    let h = load_dir(
        &dir,
        &LoadOptions {
            history: HistoryPolicy::Full,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let schemas: BTreeSet<i64> = h.commits.iter().map(|c| c.schema.0).collect();
    assert!(
        schemas.len() >= 2,
        "{:?}",
        h.commits.iter().map(|c| c.schema).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn mor_compacted_has_no_log_files() {
    let Some(root) = hudi_root() else { return };
    let t = load_dir(&root.join("mor_compacted"), &LoadOptions::default())
        .await
        .unwrap();
    assert_eq!(t.properties["dlm.hudi.table_type"], "MERGE_ON_READ");
    assert!(t.blockers.is_empty(), "{:?}", t.blockers);
    let h = load_dir(
        &root.join("mor_compacted"),
        &LoadOptions {
            history: HistoryPolicy::Full,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    // The deltacommit that only wrote logs is folded into the compaction.
    assert!(
        h.dropped_history.iter().any(|d| d.reason.contains("log files")),
        "{:?}",
        h.dropped_history
    );
    assert_eq!(h.commits.last().unwrap().summary["hudi.action"], "commit");
}
