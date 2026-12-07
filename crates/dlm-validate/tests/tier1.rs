//! Tier 1 against plans over real local files.

use dlm_model::footer::FooterInfo;
use dlm_model::ids::{ObjectUrl, TableIdent, TimestampMicros};
use dlm_model::plan::*;
use dlm_model::schema::DataType;
use dlm_model::table::*;
use dlm_model::value::Value;
use dlm_storage::Storage;
use dlm_validate::tier1::{Tier1Options, check_plan, spec_arities};
use std::collections::BTreeMap;

struct Fixture {
    _dir: tempfile::TempDir,
    root: ObjectUrl,
    plan: MigrationPlan,
}

fn col(id: i64, name: &str, children: Vec<PlannedColumn>) -> PlannedColumn {
    PlannedColumn {
        column_id: id,
        name: name.into(),
        ty: DataType::Int64,
        nullable: true,
        initial_default: None,
        default_value: None,
        children,
    }
}

fn data_file(root: &ObjectUrl, name: &str, size: u64, rows: u64) -> DataFile {
    DataFile {
        key: root.join(name).unwrap(),
        format: FileFormat::Parquet,
        size,
        record_count: rows,
        spec: SpecId(0),
        partition: vec![Value::Int(1)],
        binding: ColumnBinding::FieldIds,
        writer_schema: None,
        stats: None,
        etag: None,
        sequence_number: None,
    }
}

fn planned(f: DataFile) -> PlannedFile {
    PlannedFile {
        footer: Some(FooterInfo {
            footer_size: 10,
            file_size: f.size,
            num_rows: f.record_count,
            row_group_count: 1,
            has_field_ids: true,
            columns: vec![],
            created_by: None,
        }),
        file: f,
        partition_spec: Some(0),
        name_map: None,
        column_stats: BTreeMap::new(),
    }
}

fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("data")).unwrap();
    std::fs::write(dir.path().join("data/a.parquet"), vec![0u8; 100]).unwrap();
    std::fs::write(dir.path().join("data/b.parquet"), vec![0u8; 50]).unwrap();
    let root = ObjectUrl::parse(dir.path().to_str().unwrap()).unwrap().as_dir();
    let a = planned(data_file(&root, "data/a.parquet", 100, 10));
    let b = planned(data_file(&root, "data/b.parquet", 50, 5));
    let mut positions = roaring::RoaringTreemap::new();
    positions.insert(0);
    positions.insert(9);
    let table = TablePlan {
        key: TableKey(0),
        source: TableLocator::new(TableIdent::new(["db"], "t"), SourceFormat::Iceberg, root.clone()),
        source_format: SourceFormat::Iceberg,
        source_uuid: None,
        target_schema: "main".into(),
        target_table: "t".into(),
        table_uuid: uuid::Uuid::nil(),
        path: root.clone(),
        columns: vec![col(1, "id", vec![]), col(2, "s", vec![col(3, "a", vec![])])],
        reserved_columns: vec![col(4, "dropped", vec![])],
        partition_specs: vec![PlannedPartitionSpec {
            index: 0,
            source_spec: SpecId(0),
            fields: vec![PlannedPartitionField {
                key_index: 0,
                column_id: 1,
                transform: Transform::Identity,
                source_position: 0,
            }],
        }],
        name_maps: vec![],
        route: Route::MetadataOnly,
        options: BTreeMap::new(),
        refs: vec![],
        source_watermark: Some("1".into()),
    };
    let snapshots = vec![
        PlannedSnapshot {
            ordinal: 0,
            committed_at: TimestampMicros(1),
            author: "ducklake-migrate".into(),
            commit_message: None,
            extra_info: serde_json::json!({}),
            changes: vec![TableChange {
                table: TableKey(0),
                create_table: true,
                source_id: "1".into(),
                files_added: vec![a.clone()],
                files_ended: vec![],
                deletes: vec![],
                deletes_cleared: vec![],
                columns: None,
            }],
        },
        PlannedSnapshot {
            ordinal: 1,
            committed_at: TimestampMicros(2),
            author: "ducklake-migrate".into(),
            commit_message: None,
            extra_info: serde_json::json!({}),
            changes: vec![TableChange {
                table: TableKey(0),
                create_table: false,
                source_id: "2".into(),
                files_added: vec![b.clone()],
                files_ended: vec![],
                deletes: vec![PlannedDelete {
                    target: a.file.key.clone(),
                    sources: vec![PositionSource::Materialized(PositionSet(positions))],
                    expected_cardinality: Some(2),
                    target_record_count: 10,
                }],
                deletes_cleared: vec![],
                columns: None,
            }],
        },
    ];
    let plan = MigrationPlan {
        plan_id: uuid::Uuid::nil(),
        created_at: TimestampMicros(0),
        tool_version: "test".into(),
        catalog_options: Default::default(),
        spec: Default::default(),
        caps: Default::default(),
        data_path: root.join("lake").unwrap(),
        tables: vec![table],
        snapshots,
        report: Default::default(),
    };
    Fixture { _dir: dir, root, plan }
}

fn failed(r: &dlm_validate::TierReport) -> Vec<String> {
    r.failed_checks().map(|c| c.name.clone()).collect()
}

#[tokio::test]
async fn valid_plan_passes() {
    let f = fixture();
    let s = Storage::local();
    let r = check_plan(&s, &f.plan, &Tier1Options::default()).await;
    let t = &r["main.t"];
    assert!(t.passed(), "{t:#?}");
    assert_eq!(t.checks.len(), 7);
}

#[tokio::test]
async fn missing_or_changed_files_fail() {
    let mut f = fixture();
    let s = Storage::local();
    f.plan.snapshots[0].changes[0].files_added[0].file.size = 101;
    f.plan.snapshots[0].changes[0].files_added[0].footer = None;
    std::fs::remove_file(f.root.join("data/b.parquet").unwrap().to_file_path().unwrap()).unwrap();
    let r = check_plan(&s, &f.plan, &Tier1Options::default()).await;
    let t = &r["main.t"];
    assert_eq!(failed(t), vec!["files_exist"]);
    let c = t.checks.iter().find(|c| c.name == "files_exist").unwrap();
    assert_eq!(c.violations.len(), 2, "{:?}", c.violations);
    assert!(c.violations.iter().any(|v| v.contains("size 100 but planned 101")));
}

#[tokio::test]
async fn etag_mismatch_fails() {
    let mut f = fixture();
    let s = Storage::local();
    f.plan.snapshots[0].changes[0].files_added[0].file.etag = Some("\"nope\"".into());
    let r = check_plan(&s, &f.plan, &Tier1Options::default()).await;
    assert_eq!(failed(&r["main.t"]), vec!["files_exist"]);
    // The real etag passes.
    let meta = s
        .head(&f.plan.snapshots[0].changes[0].files_added[0].file.key)
        .await
        .unwrap();
    f.plan.snapshots[0].changes[0].files_added[0].file.etag = meta.etag.map(|e| format!("\"{e}\""));
    let r = check_plan(&s, &f.plan, &Tier1Options::default()).await;
    assert!(r["main.t"].passed());
}

#[tokio::test]
async fn structural_violations_fail() {
    let mut f = fixture();
    let s = Storage::local();
    let opts = Tier1Options {
        skip_storage: true,
        ..Default::default()
    };
    // Duplicate field id, duplicate file, footer disagreement, bad arity.
    f.plan.tables[0].reserved_columns.push(col(3, "dup", vec![]));
    let a = f.plan.snapshots[0].changes[0].files_added[0].clone();
    f.plan.snapshots[1].changes[0].files_added.push(a);
    f.plan.snapshots[1].changes[0].files_added[0]
        .footer
        .as_mut()
        .unwrap()
        .num_rows = 6;
    f.plan.snapshots[1].changes[0].files_added[0].file.partition = vec![];
    let r = check_plan(&s, &f.plan, &opts).await;
    let t = &r["main.t"];
    let mut names = failed(t);
    names.sort();
    assert_eq!(
        names,
        vec![
            "field_ids_unique",
            "footer_record_count",
            "no_duplicate_files",
            "partition_arity"
        ]
    );
    let fid = t.checks.iter().find(|c| c.name == "field_ids_unique").unwrap();
    assert!(
        fid.violations[0].contains("column_id 3 used by s.a, (reserved).dup"),
        "{fid:?}"
    );
    // A skipped storage check is a warning, not a pass by omission of failures.
    assert!(t.checks.iter().any(|c| c.name == "files_exist" && c.warning));
}

#[tokio::test]
async fn source_spec_arity_is_checked_when_known() {
    let f = fixture();
    let s = Storage::local();
    let mut opts = Tier1Options {
        skip_storage: true,
        ..Default::default()
    };
    let mut st = dlm_model::table::SourceTable {
        locator: f.plan.tables[0].source.clone(),
        format_version: "2".into(),
        source_uuid: None,
        current_schema: dlm_model::schema::SchemaId(0),
        schemas: BTreeMap::new(),
        specs: BTreeMap::new(),
        default_spec: SpecId(0),
        commits: vec![],
        refs: vec![],
        properties: BTreeMap::new(),
        fallback_name_map: None,
        blockers: vec![],
        dropped_history: vec![],
    };
    let field = |id| PartitionField {
        source_field: dlm_model::schema::FieldId(1),
        partition_field_id: id,
        name: format!("p{id}"),
        transform: Transform::Identity,
    };
    st.specs.insert(
        SpecId(0),
        PartitionSpec {
            id: SpecId(0),
            fields: vec![field(1000), field(1001)],
        },
    );
    opts.source_spec_arity = spec_arities([(TableKey(0), &st)]);
    let r = check_plan(&s, &f.plan, &opts).await;
    assert_eq!(failed(&r["main.t"]), vec!["partition_arity"]);
}

#[tokio::test]
async fn delete_targets_and_positions() {
    let mut f = fixture();
    let s = Storage::local();
    let opts = Tier1Options {
        skip_storage: true,
        ..Default::default()
    };
    // Delete in snapshot 0 targeting b, which only arrives in snapshot 1.
    let mut d = f.plan.snapshots[1].changes[0].deletes[0].clone();
    d.target = f.plan.snapshots[1].changes[0].files_added[0].file.key.clone();
    d.target_record_count = 5;
    f.plan.snapshots[0].changes[0].deletes.push(d);
    // Position 9 on a 10-row file is fine; on a claimed 9-row file it is not.
    f.plan.snapshots[1].changes[0].deletes[0].target_record_count = 9;
    let r = check_plan(&s, &f.plan, &opts).await;
    let t = &r["main.t"];
    let mut names = failed(t);
    names.sort();
    assert_eq!(names, vec!["delete_positions", "delete_targets"]);
    let pos = t.checks.iter().find(|c| c.name == "delete_positions").unwrap();
    assert!(
        pos.violations
            .iter()
            .any(|v| v.contains("position 9 >= record_count 9")),
        "{pos:?}"
    );
    assert!(
        pos.violations
            .iter()
            .any(|v| v.contains("target_record_count 9 != file record_count 10"))
    );
    // The snapshot-0 delete on b also has position 9 >= 5.
    assert!(
        pos.violations
            .iter()
            .any(|v| v.contains("position 9 >= record_count 5"))
    );

    // Same-change target is allowed; a pre-existing catalog file is allowed.
    let mut f = fixture();
    let b_key = f.plan.snapshots[1].changes[0].files_added[0].file.key.clone();
    f.plan.snapshots[1].changes[0].deletes[0].target = b_key;
    f.plan.snapshots[1].changes[0].deletes[0].target_record_count = 5;
    f.plan.snapshots[1].changes[0].deletes[0].sources = vec![PositionSource::Materialized(PositionSet(
        roaring::RoaringTreemap::from_iter([0u64, 4]),
    ))];
    let ext = ObjectUrl::parse("s3://b/old.parquet").unwrap();
    f.plan.snapshots[0].changes[0].deletes.push(PlannedDelete {
        target: ext.clone(),
        sources: vec![],
        expected_cardinality: None,
        target_record_count: 3,
    });
    let mut opts2 = opts.clone();
    opts2.preexisting_files.entry(TableKey(0)).or_default().insert(ext);
    let r = check_plan(&s, &f.plan, &opts2).await;
    assert!(r["main.t"].passed(), "{:#?}", r["main.t"]);
    // Cardinality mismatch.
    f.plan.snapshots[1].changes[0].deletes[0].expected_cardinality = Some(3);
    let r = check_plan(&s, &f.plan, &opts2).await;
    assert_eq!(failed(&r["main.t"]), vec!["delete_positions"]);
}
