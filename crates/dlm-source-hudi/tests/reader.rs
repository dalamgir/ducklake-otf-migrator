//! Reader tests on hudi-rs's own fixture tables (tests/fixtures/hudi-rs,
//! see NOTICE there). Expected live-file and row counts come from the `hudi`
//! 0.6 Python package (hudi-rs's own reader): `get_file_slices()` and a
//! snapshot read.

mod common;

use common::*;
use dlm_model::DlmError;
use dlm_model::ids::TimestampMicros;
use dlm_model::reader::{HistoryPolicy, LoadOptions};
use dlm_model::schema::{DataType, FieldIdSource, TimeUnit};
use dlm_model::table::{BlockerKind, BlockerScope, ColumnBinding, FileFormat, OpKind, Transform, TsSource};
use dlm_model::value::Value;
use dlm_source_hudi::SUMMARY_COUNT_FROM_FOOTER;
use dlm_storage::Storage;
use std::collections::BTreeSet;

fn history(policy: HistoryPolicy) -> LoadOptions {
    LoadOptions {
        history: policy,
        ..Default::default()
    }
}

/// (fixture, live base files, rows) from the `hudi` Python package.
const COW: &[(&str, usize, u64)] = &[
    ("cow_v6_nonpartitioned", 1, 4),
    ("cow_v6_simplekeygen_nonhivestyle", 3, 4),
    ("cow_v6_simplekeygen_nonhivestyle_overwritetable", 1, 1),
    ("cow_v6_timebasedkeygen_nonhivestyle", 4, 4),
    ("cow_v8_complexkeygen_hivestyle", 3, 4),
    ("cow_v8_nonpartitioned", 1, 4),
    ("cow_v8_simplekeygen_nonhivestyle", 3, 4),
    ("cow_v9_txns_simple_nometa", 5, 12),
];

#[tokio::test]
async fn cow_latest_matches_hudi_python_and_footers() {
    let storage = Storage::local();
    for (name, files, rows) in COW {
        let (_g, root) = unpack(name);
        let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
        assert_eq!(t.commits.len(), 1, "{name}");
        let c = &t.commits[0];
        assert_eq!(c.operation, OpKind::LatestState);
        assert_eq!(c.timestamp_source, TsSource::Metadata);
        assert!(c.files_removed.is_empty());
        assert_eq!(c.files_added.len(), *files, "{name}");
        assert_eq!(live_rows(&t), *rows, "{name}");
        assert_eq!(
            c.summary.get(SUMMARY_COUNT_FROM_FOOTER),
            None,
            "{name}: counts from commit metadata"
        );
        assert_eq!(t.refs[0].source_id, c.source_id);
        // numWrites and fileSizeInBytes agree with the footers.
        for f in &c.files_added {
            assert_eq!(f.format, FileFormat::Parquet);
            assert!(f.key.relative_to(&t.locator.location).is_some(), "{}", f.key);
            let footer = dlm_parquet::read_footer(&storage, &f.key, None).await.unwrap();
            assert_eq!(footer.num_rows, f.record_count, "{}", f.key);
            assert_eq!(footer.file_size, f.size, "{}", f.key);
            let ColumnBinding::ByName(m) = &f.binding else {
                panic!("{name}: {:?}", f.binding)
            };
            assert!(
                m.entries
                    .iter()
                    .all(|e| !e.source_name.starts_with("_hoodie_") && !e.is_partition)
            );
            assert_eq!(f.writer_schema, Some(t.current_schema));
        }
        // Meta columns are not table columns.
        assert!(
            t.schema().fields.iter().all(|f| !f.name.starts_with("_hoodie_")),
            "{name}"
        );
        assert_eq!(t.schema().id_source, FieldIdSource::Allocated);
        assert!(
            !t.blockers.iter().any(|b| b.kind != BlockerKind::LostFeature),
            "{name}: {:?}",
            t.blockers
        );
    }
}

#[tokio::test]
async fn completion_time_and_versions() {
    let (_g, root) = unpack("cow_v8_nonpartitioned");
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    assert_eq!(t.format_version, "8");
    let c = &t.commits[0];
    // 20250713010536861_20250713010537206.commit: requested vs completed.
    assert_eq!(c.source_id, "20250713010536861");
    assert_eq!(c.committed_at, TimestampMicros(1_752_368_737_206_000));
    // v6 records no completion time: the requested time stands in.
    let (_g6, root6) = unpack("cow_v6_nonpartitioned");
    let t6 = load_dir(&root6, &LoadOptions::default()).await.unwrap();
    assert_eq!(t6.format_version, "6");
    assert_eq!(t6.commits[0].committed_at, TimestampMicros(1_713_461_751_906_000));
}

#[tokio::test]
async fn schema_types_from_avro() {
    let (_g, root) = unpack("cow_v8_complexkeygen_hivestyle");
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    let s = t.schema();
    let ty = |n: &str| s.top_level(n).unwrap().ty.clone();
    assert_eq!(ty("id"), DataType::Int32);
    assert_eq!(
        ty("decimalField"),
        DataType::Decimal {
            precision: 10,
            scale: 5
        }
    );
    assert_eq!(ty("dateField"), DataType::Date);
    assert_eq!(ty("timestampField"), DataType::TimestampTz { unit: TimeUnit::Micros });
    assert_eq!(ty("binaryField"), DataType::Binary);
    let DataType::List { element } = ty("arrayField") else {
        panic!()
    };
    let DataType::Struct { fields } = &element.ty else {
        panic!()
    };
    assert_eq!(fields[0].name, "arr_struct_f1");
    assert!(matches!(ty("mapField"), DataType::Map { .. }));
    // Field ids are unique across the tree.
    let ids: Vec<i64> = s.all_fields().iter().map(|f| f.id.0).collect();
    assert_eq!(ids.len(), ids.iter().collect::<BTreeSet<_>>().len());
}

#[tokio::test]
async fn partitions_hive_and_plain_segments() {
    // Hive-style k=v, two fields (COMPLEX key generator).
    let (_g, root) = unpack("cow_v8_complexkeygen_hivestyle");
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    let spec = &t.specs[&t.default_spec];
    let names: Vec<&str> = spec.fields.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["byteField", "shortField"]);
    assert!(spec.fields.iter().all(|f| f.transform == Transform::Identity));
    assert_eq!(
        spec.fields[0].source_field,
        t.schema().top_level("byteField").unwrap().id
    );
    let mut parts: Vec<Vec<Value>> = t.commits[0].files_added.iter().map(|f| f.partition.clone()).collect();
    parts.sort_by_key(|p| format!("{p:?}"));
    assert_eq!(
        parts,
        vec![
            vec![Value::Int(10), Value::Int(300)],
            vec![Value::Int(20), Value::Int(100)],
            vec![Value::Int(30), Value::Int(100)]
        ]
    );
    // Plain segments (hive_style_partitioning=false): positional values, no blocker,
    // since Hudi base files carry the partition columns themselves.
    let (_g2, root2) = unpack("cow_v8_simplekeygen_nonhivestyle");
    let t2 = load_dir(&root2, &LoadOptions::default()).await.unwrap();
    assert_eq!(t2.specs[&t2.default_spec].fields.len(), 1);
    let vals: BTreeSet<String> = t2.commits[0]
        .files_added
        .iter()
        .map(|f| format!("{:?}", f.partition))
        .collect();
    assert_eq!(vals.len(), 3);
    assert!(t2.blockers.is_empty(), "{:?}", t2.blockers);
    // String partition values (v9).
    let (_g3, root3) = unpack("cow_v9_txns_simple_nometa");
    let t3 = load_dir(&root3, &LoadOptions::default()).await.unwrap();
    assert!(
        t3.commits[0]
            .files_added
            .iter()
            .any(|f| f.partition == vec![Value::String("apac".into())])
    );
}

#[tokio::test]
async fn timestamp_keygen_drops_the_spec_with_a_note() {
    let (_g, root) = unpack("cow_v6_timebasedkeygen_nonhivestyle");
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    assert!(t.specs[&t.default_spec].is_unpartitioned());
    assert!(t.commits[0].files_added.iter().all(|f| f.partition.is_empty()));
    assert_eq!(t.blockers.len(), 1);
    assert_eq!(t.blockers[0].kind, BlockerKind::LostFeature);
    assert!(
        t.blockers[0].detail.contains("TimestampBasedKeyGenerator"),
        "{}",
        t.blockers[0].detail
    );
}

#[tokio::test]
async fn mor_with_log_files_is_refused_with_a_report() {
    // One file group with a log file, one compacted: the logged group is a
    // blocker naming it and its base file is left out.
    let (_g, root) = unpack("mor_v6_nonpartitioned");
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    let mor: Vec<_> = t.blockers.iter().filter(|b| b.kind == BlockerKind::MorLogs).collect();
    assert_eq!(mor.len(), 1, "{:?}", t.blockers);
    assert!(
        mor[0].detail.contains("d206069c-22c8-4532-b9ea-3cf4282342c4-0"),
        "{}",
        mor[0].detail
    );
    let BlockerScope::File(log) = &mor[0].scope else {
        panic!()
    };
    assert!(log.as_str().contains(".log."), "{log}");
    assert_eq!(t.commits[0].files_added.len(), 1);
    assert!(!t.commits[0].files_added[0].key.as_str().contains("d206069c"));
    assert_eq!(t.commits[0].summary["dlm.hudi.file_groups_with_logs"], "1");
    assert_eq!(t.properties["dlm.hudi.table_type"], "MERGE_ON_READ");

    // v9 MOR whose only file group has logs.
    let (_g2, root2) = unpack("mor_v9_nonpart_3commits");
    let t2 = load_dir(&root2, &LoadOptions::default()).await.unwrap();
    assert_eq!(t2.format_version, "9");
    assert_eq!(t2.blockers.iter().filter(|b| b.kind == BlockerKind::MorLogs).count(), 1);
    assert!(t2.commits[0].files_added.is_empty());
}

#[tokio::test]
async fn empty_table_has_a_schema_and_no_commits() {
    let (_g, root) = unpack("cow_v6_empty");
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    assert!(t.commits.is_empty());
    assert!(t.refs.is_empty());
    assert_eq!(t.schema().fields.len(), 3);
}

#[tokio::test]
async fn unsupported_table_version_is_refused() {
    let (_g, root) = unpack("cow_v6_nonpartitioned");
    let p = root.join(".hoodie/hoodie.properties");
    let props = std::fs::read_to_string(&p).unwrap();
    std::fs::write(&p, props.replace("hoodie.table.version=6", "hoodie.table.version=5")).unwrap();
    let e = load_dir(&root, &LoadOptions::default()).await.unwrap_err();
    assert!(matches!(e, DlmError::Unsupported(_)), "{e}");
    assert!(e.to_string().contains("6, 8, and 9"), "{e}");
}

#[tokio::test]
async fn metadata_only_bootstrap_skeleton_is_refused() {
    // A bootstrapped table whose live base file is still the skeleton
    // (instant 00000000000001), as hudi-rs main refuses it.
    let (_g, root) = unpack("cow_v8_nonpartitioned");
    let p = root.join(".hoodie/hoodie.properties");
    let mut props = std::fs::read_to_string(&p).unwrap();
    props.push_str("hoodie.bootstrap.base.path=file:///elsewhere/source\n");
    std::fs::write(&p, props).unwrap();
    let skeleton = root.join("0000aaaa-0000-0000-0000-000000000000-0_0-0-0_00000000000001.parquet");
    std::fs::copy(
        root.join("2746610d-ad02-4adb-a038-5cbb99cbd455-0_0-75-100_20250713010536861.parquet"),
        &skeleton,
    )
    .unwrap();
    let e = load_dir(&root, &LoadOptions::default()).await.unwrap_err();
    assert!(matches!(e, DlmError::Unsupported(_)), "{e}");
    assert!(e.to_string().contains("bootstrap"), "{e}");
}

#[tokio::test]
async fn record_count_falls_back_to_the_footer() {
    // Strip numWrites from the commit metadata (v6: JSON): counts come from footers.
    let (_g, root) = unpack("cow_v6_nonpartitioned");
    let tl = root.join(".hoodie");
    for e in std::fs::read_dir(&tl).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "commit") {
            let s = std::fs::read_to_string(&p).unwrap();
            std::fs::write(&p, s.replace("\"numWrites\"", "\"numWritesGone\"")).unwrap();
        }
    }
    let t = load_dir(&root, &LoadOptions::default()).await.unwrap();
    assert_eq!(live_rows(&t), 4);
    assert_eq!(t.commits[0].summary[SUMMARY_COUNT_FROM_FOOTER], "1");
}

#[tokio::test]
async fn check_files_fills_etags() {
    let (_g, root) = unpack("cow_v8_complexkeygen_hivestyle");
    let opts = LoadOptions {
        check_files: true,
        ..Default::default()
    };
    let t = load_dir(&root, &opts).await.unwrap();
    assert!(t.commits[0].files_added.iter().all(|f| f.etag.is_some()));
}

// ------------------------------------------------------------------- history

#[tokio::test]
async fn history_full_diffs_file_slices_per_instant() {
    // Two upserts into one file group: the second rewrites the base file.
    let (_g, root) = unpack("cow_v8_nonpartitioned");
    let t = load_dir(&root, &history(HistoryPolicy::Full)).await.unwrap();
    assert_eq!(t.commits.len(), 2, "{:?}", t.dropped_history);
    let (a, b) = (&t.commits[0], &t.commits[1]);
    assert_eq!(a.source_id, "20250713010535797");
    assert_eq!(b.parent.as_deref(), Some("20250713010535797"));
    assert!(a.committed_at < b.committed_at);
    assert_eq!(a.files_added.len(), 1);
    assert_eq!(b.files_removed, vec![a.files_added[0].key.clone()]);
    assert_eq!(b.files_added.len(), 1);
    assert_eq!(b.operation, OpKind::Overwrite);
    // The replay ends at the latest state.
    let latest = load_dir(&root, &LoadOptions::default()).await.unwrap();
    assert_eq!(b.files_added[0].key, latest.commits[0].files_added[0].key);
}

#[tokio::test]
async fn history_replay_matches_latest_and_last_n() {
    for (name, _, _) in COW {
        let (_g, root) = unpack(name);
        let latest = load_dir(&root, &LoadOptions::default()).await.unwrap();
        let full = load_dir(&root, &history(HistoryPolicy::Full)).await.unwrap();
        let mut live: BTreeSet<String> = BTreeSet::new();
        for c in &full.commits {
            for k in &c.files_removed {
                assert!(live.remove(k.as_str()), "{name}: removes unknown {k}");
            }
            for f in &c.files_added {
                assert!(live.insert(f.key.to_string()), "{name}: adds {} twice", f.key);
            }
        }
        let want: BTreeSet<String> = latest.commits[0]
            .files_added
            .iter()
            .map(|f| f.key.to_string())
            .collect();
        assert_eq!(live, want, "{name}");
        let last = load_dir(&root, &history(HistoryPolicy::Last(1))).await.unwrap();
        assert_eq!(last.commits.len(), 1, "{name}");
        let one: BTreeSet<String> = last.commits[0].files_added.iter().map(|f| f.key.to_string()).collect();
        assert_eq!(one, want, "{name}: the first kept commit is a full state");
        // Every dropped or kept instant is accounted for.
        assert_eq!(
            full.commits.len() + full.dropped_history.len(),
            last.commits.len() + last.dropped_history.len(),
            "{name}"
        );
    }
}

#[tokio::test]
async fn history_replace_commit_and_since() {
    let (_g, root) = unpack("cow_v6_simplekeygen_nonhivestyle_overwritetable");
    let full = load_dir(&root, &history(HistoryPolicy::Full)).await.unwrap();
    let last = full.commits.last().unwrap();
    assert_eq!(last.summary["hudi.action"], "replacecommit");
    assert_eq!(last.operation, OpKind::Overwrite);
    assert_eq!(
        full.commits
            .iter()
            .map(|c| c.files_added.len() as i64 - c.files_removed.len() as i64)
            .sum::<i64>(),
        1
    );
    let since = load_dir(&root, &history(HistoryPolicy::Since(last.committed_at)))
        .await
        .unwrap();
    assert!(since.commits.len() <= 2);
    assert_eq!(since.commits.last().unwrap().source_id, last.source_id);
}

#[tokio::test]
async fn history_skips_instants_whose_files_were_cleaned() {
    let (_g, root) = unpack("cow_v8_nonpartitioned");
    // The cleaner removes the first instant's base file.
    std::fs::remove_file(root.join("2746610d-ad02-4adb-a038-5cbb99cbd455-0_0-54-79_20250713010535797.parquet"))
        .unwrap();
    let t = load_dir(&root, &history(HistoryPolicy::Full)).await.unwrap();
    assert_eq!(t.commits.len(), 1);
    assert_eq!(t.commits[0].source_id, "20250713010536861");
    assert_eq!(t.commits[0].files_added.len(), 1);
    assert_eq!(t.dropped_history.len(), 1);
    assert_eq!(t.dropped_history[0].source_id, "20250713010535797");
}

#[tokio::test]
async fn history_folds_mor_log_states() {
    let (_g, root) = unpack("mor_v6_nonpartitioned");
    let t = load_dir(&root, &history(HistoryPolicy::Full)).await.unwrap();
    // Deltacommits that leave log files can't be represented; the live state is refused.
    assert!(
        t.dropped_history.iter().any(|d| d.reason.contains("log files")),
        "{:?}",
        t.dropped_history
    );
    assert!(t.blockers.iter().any(|b| b.kind == BlockerKind::MorLogs));
}
