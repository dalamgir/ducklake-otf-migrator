mod common;

use common::*;
use dlm_model::DlmError;
use dlm_model::ids::TimestampMicros;
use dlm_model::reader::{HistoryPolicy, LoadOptions};
use dlm_model::schema::{DataType, FieldId, FieldIdSource};
use dlm_model::table::{
    BlockerKind, BlockerScope, ColumnBinding, DeleteChange, NameMap, OpKind, PositionSource, RewriteReason, TsSource,
};
use dlm_model::value::Value;
use dlm_source_delta::schema::SYNTHETIC_ID_BASE;
use std::collections::BTreeSet;
use std::path::Path;

fn by_name(b: &ColumnBinding) -> &NameMap {
    match b {
        ColumnBinding::ByName(m) => m,
        other => panic!("expected ByName, got {other:?}"),
    }
}

fn history(policy: HistoryPolicy) -> LoadOptions {
    LoadOptions {
        history: policy,
        ..Default::default()
    }
}

/// Live rows from our model equal kernel's own scan count (numRecords - |DV|).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_rows_match_kernel_scan() {
    for rel in [
        "delta-rs/table-with-dv-small",
        "delta-io/dv-with-columnmapping",
        "delta-io/dv-partitioned-with-checkpoint",
        "kernel/with-short-dv",
        "delta-io/basic-with-inserts-deletes-checkpoint",
        "delta-io/multi-part-checkpoint",
        "delta-io/v2-checkpoint-parquet",
        "delta-io/table-with-columnmapping-mode-id",
        "delta-io/table-with-columnmapping-mode-name",
        "delta-io/data-reader-timestamp_ntz-name-mode",
        "kernel/basic_partitioned",
    ] {
        let t = load(rel).await;
        let expected = kernel_row_count(&fixture(rel));
        assert_eq!(live_rows(&t), expected, "{rel}");
        let c = &t.commits[0];
        assert_eq!(c.operation, OpKind::LatestState);
        assert!(
            c.files_added.iter().all(|f| f.record_count > 0),
            "{rel}: numRecords present"
        );
        assert_eq!(c.summary.get("dlm.files_missing_num_records"), None);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dv_small_descriptor() {
    let t = load("delta-rs/table-with-dv-small").await;
    let c = &t.commits[0];
    assert_eq!(c.files_added.len(), 1);
    let f = &c.files_added[0];
    assert_eq!(f.record_count, 10);
    assert!(f.key.as_str().starts_with("file:///"));
    assert!(f.key.as_str().ends_with(".parquet"));
    assert_eq!(c.deletes.len(), 1);
    let DeleteChange::Positions {
        target,
        source: PositionSource::DeltaDv(d),
        cardinality,
    } = &c.deletes[0]
    else {
        panic!("{:?}", c.deletes[0])
    };
    assert_eq!(target, &f.key);
    assert_eq!(*cardinality, 2);
    assert_eq!(d.cardinality, 2);
    assert_eq!(d.storage_type, "u");
    assert_eq!(d.table_root, t.locator.location.as_dir());
    assert!(t.source_uuid.as_deref().is_some_and(|u| !u.is_empty()));
    assert!(t.format_version.contains("deletionVectors"));
    assert_eq!(t.refs[0].source_id, "1");
    // A second DV table: one DV per file with a DV, `u` storage.
    let t = load("kernel/with-short-dv").await;
    assert_eq!(t.commits[0].deletes.len(), 1);
    assert!(matches!(
        &t.commits[0].deletes[0],
        DeleteChange::Positions { source: PositionSource::DeltaDv(d), cardinality: 3, .. } if d.storage_type == "u"
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn column_mapping_id_mode() {
    let t = load("delta-io/table-with-columnmapping-mode-id").await;
    let s = t.schema();
    assert_eq!(s.id_source, FieldIdSource::Native);
    assert_eq!(s.fields[0].name, "ByteType");
    assert_eq!(s.fields[0].id, FieldId(1));
    assert_eq!(s.fields[0].physical(), "col-91e8b36f-2559-4aa7-b451-d30f24d5bf28");
    // All top-level ids are the delta.columnMapping.id values (<= maxColumnId 30).
    assert!(s.fields.iter().all(|f| f.id.0 >= 1 && f.id.0 <= 30));
    let has_collection = s
        .all_fields()
        .iter()
        .any(|f| matches!(f.ty, DataType::List { .. } | DataType::Map { .. }));
    let f = &t.commits[0].files_added[0];
    if has_collection {
        // list/map children have no native ids: FieldIds can't bind them.
        let m = by_name(&f.binding);
        assert_eq!(m.entries[0].source_name, "col-91e8b36f-2559-4aa7-b451-d30f24d5bf28");
        assert!(s.all_fields().iter().any(|f| f.id.0 >= SYNTHETIC_ID_BASE));
    } else {
        assert_eq!(f.binding, ColumnBinding::FieldIds);
        assert!(t.fallback_name_map.is_some());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn column_mapping_name_mode_and_stats_by_physical_name() {
    let t = load("delta-io/table-with-columnmapping-mode-name").await;
    let s = t.schema();
    let f = &t.commits[0].files_added[0];
    let m = by_name(&f.binding);
    for (e, field) in m.entries.iter().zip(&s.fields) {
        assert_eq!(e.field_id, field.id);
        assert_eq!(e.source_name, field.physical());
        assert!(e.source_name.starts_with("col-"));
        assert!(!e.is_partition);
    }
    // Stats are keyed by physical name in the log; ours are keyed by field id.
    let stats = f.stats.as_ref().expect("stats");
    assert!(!stats.columns.is_empty());
    assert!(stats.columns.keys().all(|id| s.field(*id).is_some()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partitioned_column_mapping_uses_partition_entries() {
    for (mode, key) in [
        ("id", "col-6dc68f07-711d-4f00-8bd6-1f5bc698e8ad"),
        ("name", "col-6dc68f07-711d-4f00-8bd6-1f5bc698e8ad"),
        ("none", "category"),
    ] {
        let t = load(&format!("kernel/partition_cm/{mode}")).await;
        let s = t.schema();
        let spec = &t.specs[&t.default_spec];
        assert_eq!(spec.fields.len(), 1);
        assert_eq!(spec.fields[0].name, "category");
        assert_eq!(spec.fields[0].partition_field_id, 1000);
        assert_eq!(spec.fields[0].source_field, s.top_level("category").unwrap().id);
        if mode == "none" {
            assert_eq!(s.id_source, FieldIdSource::Allocated);
            assert_eq!(s.top_level("value").unwrap().id, FieldId(1));
        } else {
            assert_eq!(s.top_level("category").unwrap().id, FieldId(2));
        }
        for f in &t.commits[0].files_added {
            match &f.binding {
                ColumnBinding::ByName(m) => {
                    let p = m.entries.iter().find(|e| e.is_partition).expect("partition entry");
                    assert_eq!(p.source_name, key, "{mode}");
                    assert_eq!(p.field_id, spec.fields[0].source_field);
                }
                ColumnBinding::NeedsRewrite(RewriteReason::NonHivePartitionLayout) => {}
                other => panic!("{mode}: {other:?}"),
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_hive_partition_layout_is_a_blocker() {
    let t = load("delta-rs/table_with_column_mapping").await;
    assert!(t.blockers.iter().any(|b| b.kind == BlockerKind::NonHivePartitionLayout));
    assert!(
        t.commits[0]
            .files_added
            .iter()
            .all(|f| f.binding == ColumnBinding::NeedsRewrite(RewriteReason::NonHivePartitionLayout))
    );
    // Hive-style with physical names in the path: fine.
    let t = load("delta-io/data-reader-timestamp_ntz-name-mode").await;
    assert!(t.blockers.is_empty(), "{:?}", t.blockers);
    for f in &t.commits[0].files_added {
        let m = by_name(&f.binding);
        let p = m.entries.iter().find(|e| e.is_partition).unwrap();
        assert_eq!(p.source_name, "col-805808af-d12a-42e5-a7ec-f1a99abb82ee");
        assert!(matches!(f.partition[0], Value::Timestamp(_) | Value::Null));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_partition_values_and_time_zone() {
    let dir = fixture("delta-io/data-reader-partition-values");
    let t = load_dir(&dir, &LoadOptions::default()).await.unwrap();
    let spec = &t.specs[&t.default_spec];
    let names: Vec<_> = spec.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names[0], "as_int");
    let files = &t.commits[0].files_added;
    assert_eq!(files.len(), 3);
    let one = files
        .iter()
        .find(|f| f.partition[0] == Value::Int(1))
        .expect("as_int=1 file");
    let col = |n: &str| names.iter().position(|x| *x == n).unwrap();
    assert_eq!(one.partition[col("as_long")], Value::Int(1));
    assert_eq!(one.partition[col("as_boolean")], Value::Boolean(false));
    assert_eq!(one.partition[col("as_float")], Value::Float32(1.0));
    assert_eq!(one.partition[col("as_double")], Value::Float64(1.0));
    assert_eq!(one.partition[col("as_string")], Value::String("1".into()));
    // The literal string "null" is a value, not NULL.
    assert_eq!(one.partition[col("as_string_lit_null")], Value::String("null".into()));
    assert_eq!(one.partition[col("as_date")], Value::Date(18878)); // 2021-09-08
    // 2021-09-08 11:11:11 UTC
    assert_eq!(one.partition[col("as_timestamp")], Value::TimestampTz(1631099471000000));
    assert_eq!(one.partition[col("as_big_decimal")], Value::Decimal(1));
    let nulls = files.iter().find(|f| f.partition[0] == Value::Null).unwrap();
    assert!(nulls.partition.iter().all(Value::is_null));
    // Hive-style paths: every file binds by name with partition entries.
    assert!(files.iter().all(|f| matches!(f.binding, ColumnBinding::ByName(_))));

    // Legacy offset-less timestamp in another zone.
    let opts = LoadOptions {
        partition_time_zone: "America/Los_Angeles".into(),
        ..Default::default()
    };
    let t = load_dir(&dir, &opts).await.unwrap();
    let one = t.commits[0]
        .files_added
        .iter()
        .find(|f| f.partition[0] == Value::Int(1))
        .unwrap();
    assert_eq!(
        one.partition[col("as_timestamp")],
        Value::TimestampTz(1631099471000000 + 7 * 3600 * 1_000_000)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_stats() {
    let t = load("delta-io/data-skipping-basic-stats-all-types").await;
    let s = t.schema();
    let f = &t.commits[0].files_added[0];
    let stats = f.stats.as_ref().unwrap();
    let mut seen_int = false;
    for field in s.all_fields() {
        if let Some(c) = stats.columns.get(&field.id) {
            if matches!(field.ty, DataType::Int32 | DataType::Int64) {
                assert!(matches!(c.min, Some(Value::Int(_))), "{}", field.name);
                seen_int = true;
            }
            if matches!(field.ty, DataType::TimestampTz { .. }) {
                assert!(matches!(c.min, Some(Value::TimestampTz(_))));
                assert_eq!(c.min_is_exact, Some(false));
            }
        }
    }
    assert!(seen_int);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn allocated_ids_without_column_mapping() {
    let t = load("delta-io/data-reader-map").await;
    let s = t.schema();
    assert_eq!(s.id_source, FieldIdSource::Allocated);
    let ids: Vec<i64> = s.all_fields().iter().map(|f| f.id.0).collect();
    let uniq: BTreeSet<_> = ids.iter().collect();
    assert_eq!(uniq.len(), ids.len());
    assert_eq!(ids[0], 1);
    let m = by_name(&t.commits[0].files_added[0].binding);
    assert_eq!(m.entries[0].source_name, s.fields[0].name);
    // map children are named key/value
    let map_entry = m.entries.iter().find(|e| e.children.len() == 2).expect("a map column");
    assert_eq!(map_entry.children[0].source_name, "key");
    assert_eq!(map_entry.children[1].source_name, "value");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_commit_timestamps() {
    let t = load("synthetic/ict").await;
    let c = &t.commits[0];
    assert_eq!(c.timestamp_source, TsSource::InCommit);
    assert_eq!(c.committed_at, TimestampMicros::from_millis(1700000002000));
    assert_eq!(live_rows(&t), 8);
    let t = load_dir(&fixture("synthetic/ict"), &history(HistoryPolicy::Full))
        .await
        .unwrap();
    let ts: Vec<_> = t
        .commits
        .iter()
        .map(|c| (c.committed_at.0 / 1000, c.timestamp_source))
        .collect();
    assert_eq!(
        ts,
        vec![(1700000000000, TsSource::InCommit), (1700000002000, TsSource::InCommit)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refusals_and_lost_features() {
    let t = load("synthetic/catalog-managed").await;
    assert!(t.blockers.iter().any(|b| b.kind == BlockerKind::CatalogManaged));

    let t = load("synthetic/lost-features").await;
    let lost: Vec<_> = t
        .blockers
        .iter()
        .filter(|b| b.kind == BlockerKind::LostFeature)
        .collect();
    assert_eq!(lost.len(), 3, "{lost:?}");
    let s = t.schema();
    assert!(
        lost.iter()
            .any(|b| b.scope == BlockerScope::Column(s.top_level("id").unwrap().id))
    );
    assert!(
        lost.iter()
            .any(|b| b.scope == BlockerScope::Column(s.top_level("v2").unwrap().id))
    );
    assert!(
        lost.iter()
            .any(|b| b.scope == BlockerScope::Table && b.detail.contains("CHECK"))
    );

    let t = load("kernel/void-column").await;
    assert!(t.blockers.iter().any(|b| b.kind == BlockerKind::UnsupportedType));

    // Geometry needs kernel's in-development geo types: refused outright.
    let e = load_dir(&fixture("kernel/table-with-geo"), &LoadOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(e, DlmError::Unsupported(_)), "{e}");
}

/// The XTable case: a DELETE with DVs writes remove+add of the same path.
/// The file must stay and the delete must survive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_dv_update_is_a_delete_not_a_file_replace() {
    let t = load_dir(&fixture("delta-rs/table-with-dv-small"), &history(HistoryPolicy::Full))
        .await
        .unwrap();
    assert_eq!(t.commits.len(), 2);
    let base = &t.commits[0];
    assert_eq!(base.source_id, "0");
    assert_eq!(base.operation, OpKind::LatestState);
    assert_eq!(base.files_added.len(), 1);
    let v1 = &t.commits[1];
    assert_eq!(v1.parent.as_deref(), Some("0"));
    assert_eq!(v1.operation, OpKind::Delete);
    assert!(v1.files_added.is_empty() && v1.files_removed.is_empty());
    assert_eq!(v1.deletes.len(), 1);
    assert!(
        matches!(&v1.deletes[0], DeleteChange::Positions { target, cardinality: 2, .. } if target == &base.files_added[0].key)
    );
}

/// Replaying the full history yields the same live files and DVs as the
/// latest snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_replay_matches_latest() {
    for rel in [
        "delta-io/dv-partitioned-with-checkpoint",
        "delta-io/basic-with-inserts-deletes-checkpoint",
        "delta-io/delete-re-add-same-file-different-transactions",
        "delta-io/multi-part-checkpoint",
    ] {
        let latest = load(rel).await;
        let full = load_dir(&fixture(rel), &history(HistoryPolicy::Full)).await.unwrap();
        let mut live: std::collections::BTreeMap<String, Option<u64>> = Default::default();
        for c in &full.commits {
            for k in &c.files_removed {
                live.remove(k.as_str());
            }
            for f in &c.files_added {
                live.insert(f.key.to_string(), None);
            }
            for d in &c.deletes {
                match d {
                    DeleteChange::Clear { target } => {
                        live.insert(target.to_string(), None);
                    }
                    DeleteChange::Positions {
                        target, cardinality, ..
                    } => {
                        live.insert(target.to_string(), Some(*cardinality));
                    }
                    _ => panic!(),
                }
            }
        }
        let mut want: std::collections::BTreeMap<String, Option<u64>> = latest.commits[0]
            .files_added
            .iter()
            .map(|f| (f.key.to_string(), None))
            .collect();
        for d in &latest.commits[0].deletes {
            if let DeleteChange::Positions {
                target, cardinality, ..
            } = d
            {
                want.insert(target.to_string(), Some(*cardinality));
            }
        }
        assert_eq!(live, want, "{rel}");
        let versions: Vec<_> = full.commits.iter().map(|c| c.sequence_number).collect();
        assert!(versions.windows(2).all(|w| w[1] == w[0] + 1), "{rel}: {versions:?}");
    }
    // DV replaced in place: Clear + Positions on the same target.
    let full = load_dir(
        &fixture("delta-io/dv-partitioned-with-checkpoint"),
        &history(HistoryPolicy::Full),
    )
    .await
    .unwrap();
    assert!(full.commits.iter().any(|c| matches!(
        c.deletes.as_slice(),
        [DeleteChange::Clear { target: a }, DeleteChange::Positions { target: b, .. }] if a == b
    )));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_last_and_since() {
    let dir = fixture("delta-io/basic-with-inserts-deletes-checkpoint");
    let t = load_dir(&dir, &history(HistoryPolicy::Last(3))).await.unwrap();
    let ids: Vec<_> = t.commits.iter().map(|c| c.source_id.as_str()).collect();
    assert_eq!(ids, vec!["11", "12", "13"]);
    assert_eq!(t.commits[0].operation, OpKind::LatestState);
    // since: everything is after the epoch -> full history from 0
    let t = load_dir(&dir, &history(HistoryPolicy::Since(TimestampMicros(0))))
        .await
        .unwrap();
    assert_eq!(t.commits[0].source_id, "0");
    assert_eq!(t.commits.len(), 14);
    // since the far future -> just the latest state
    let t = load_dir(&dir, &history(HistoryPolicy::Since(TimestampMicros(i64::MAX))))
        .await
        .unwrap();
    assert_eq!(t.commits.len(), 1);
    assert_eq!(t.commits[0].source_id, "13");
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let p = e.path();
        let dst = to.join(e.file_name());
        if p.is_dir() {
            copy_dir(&p, &dst);
        } else {
            std::fs::copy(&p, &dst).unwrap();
        }
    }
}

/// Vacuumed files move the earliest replayable version forward.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_starts_after_vacuumed_files() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    copy_dir(&fixture("delta-io/basic-with-inserts-deletes-checkpoint"), &dir);
    let full = load_dir(&dir, &history(HistoryPolicy::Full)).await.unwrap();
    // The file removed by version 5.
    let v5 = full.commits.iter().find(|c| c.source_id == "5").unwrap();
    let gone = v5.files_removed[0].to_file_path().unwrap();
    std::fs::remove_file(&gone).unwrap();
    let t = load_dir(&dir, &history(HistoryPolicy::Full)).await.unwrap();
    assert_eq!(t.commits[0].source_id, "5");
    assert_eq!(t.commits[0].operation, OpKind::LatestState);
    let dropped: Vec<_> = t.dropped_history.iter().map(|d| d.source_id.as_str()).collect();
    assert_eq!(dropped, vec!["0", "1", "2", "3", "4"]);
    // Latest still loads; check_files flags nothing because the file is not live.
    let opts = LoadOptions {
        check_files: true,
        ..Default::default()
    };
    let t = load_dir(&dir, &opts).await.unwrap();
    assert!(t.blockers.is_empty(), "{:?}", t.blockers);
    assert!(t.commits[0].files_added.iter().all(|f| f.etag.is_some()));
}

/// dataChange=false rewrites are compactions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn data_change_false_is_compaction() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    copy_dir(&fixture("synthetic/ict"), &dir);
    let v2 = [
        r#"{"commitInfo":{"timestamp":1700000004500,"inCommitTimestamp":1700000004000,"operation":"OPTIMIZE"}}"#,
        r#"{"remove":{"path":"part-0.parquet","deletionTimestamp":1700000004000,"dataChange":false}}"#,
        r#"{"remove":{"path":"part-1.parquet","deletionTimestamp":1700000004000,"dataChange":false}}"#,
        r#"{"add":{"path":"part-2.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":false,"stats":"{\"numRecords\":8}"}}"#,
    ]
    .join("\n");
    std::fs::write(dir.join("_delta_log/00000000000000000002.json"), v2).unwrap();
    // The earliest-replayable check HEADs removed files: make them exist.
    for f in ["part-0.parquet", "part-1.parquet", "part-2.parquet"] {
        std::fs::write(dir.join(f), b"x").unwrap();
    }
    let t = load_dir(&dir, &history(HistoryPolicy::Full)).await.unwrap();
    let last = t.commits.last().unwrap();
    assert_eq!(last.operation, OpKind::Compaction);
    assert_eq!(last.files_removed.len(), 2);
    assert_eq!(last.files_added.len(), 1);
    assert_eq!(
        last.summary.get("delta.operation").map(String::as_str),
        Some("OPTIMIZE")
    );
}

/// Spark-written tables from stream S5 (`$DLM_FIXTURES/delta/<table>`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s5_spark_fixtures() {
    let Ok(root) = std::env::var("DLM_FIXTURES") else {
        println!("DLM_FIXTURES unset; skipping Spark Delta fixtures");
        return;
    };
    let base = Path::new(&root).join("delta");
    let Ok(rd) = std::fs::read_dir(&base) else {
        println!("{} missing; skipping", base.display());
        return;
    };
    for e in rd {
        let dir = e.unwrap().path();
        if !dir.join("_delta_log").is_dir() {
            continue;
        }
        match load_dir(&dir, &LoadOptions::default()).await {
            Ok(t) => {
                assert_eq!(live_rows(&t), kernel_row_count(&dir), "{}", dir.display());
                let binding = t.commits[0].files_added.first().map(|f| match &f.binding {
                    ColumnBinding::ByName(_) => "by_name".to_string(),
                    b => format!("{b:?}"),
                });
                println!(
                    "{}: {} files, {} live rows, binding {binding:?}, blockers {:?}",
                    dir.display(),
                    t.commits[0].files_added.len(),
                    live_rows(&t),
                    t.blockers.iter().map(|b| b.kind.clone()).collect::<Vec<_>>()
                );
                let full = load_dir(&dir, &history(HistoryPolicy::Full)).await.unwrap();
                assert!(!full.commits.is_empty());
            }
            Err(DlmError::Unsupported(m)) => println!("{}: unsupported: {m}", dir.display()),
            Err(e) => panic!("{}: {e}", dir.display()),
        }
    }
}
