//! End-to-end planner tests on hand-built tables.

use crate::test_support::*;
use crate::*;
use dlm_model::ids::TimestampMicros;
use dlm_model::plan::MigrationPlan;
use dlm_model::reader::HistoryPolicy;
use dlm_model::schema::{DataType, Field};
use dlm_model::table::*;
use dlm_model::value::Value;

fn run(inputs: Vec<PlannerInput>) -> MigrationPlan {
    plan(inputs, &features(), &usage(), &opts()).unwrap()
}

fn table<'a>(p: &'a MigrationPlan, name: &str) -> &'a TablePlan {
    p.tables.iter().find(|t| t.target_table == name).unwrap()
}

#[test]
fn latest_plan_chunks_orders_and_tags_snapshots() {
    let mut o = opts();
    o.caps.import_chunk_files = 2;
    // Input order is z, a: keys follow target names.
    let p = plan(
        vec![
            input(table_with_files("zeta", 5), "main", "zeta"),
            input(table_with_files("alpha", 1), "main", "alpha"),
        ],
        &features(),
        &usage(),
        &o,
    )
    .unwrap();
    assert_eq!(p.tables[0].target_table, "alpha");
    assert_eq!(p.tables[1].target_table, "zeta");
    assert_eq!(p.snapshots.len(), 1 + 3);
    let tables: Vec<u32> = p.snapshots.iter().map(|s| s.changes[0].table.0).collect();
    assert_eq!(tables, vec![0, 1, 1, 1]);
    let creates: Vec<bool> = p.snapshots.iter().map(|s| s.changes[0].create_table).collect();
    assert_eq!(creates, vec![true, true, false, false]);
    let sizes: Vec<usize> = p.snapshots.iter().map(|s| s.changes[0].files_added.len()).collect();
    assert_eq!(sizes, vec![1, 2, 2, 1]);
    for (i, s) in p.snapshots.iter().enumerate() {
        assert_eq!(s.ordinal, i as u64);
        assert_eq!(s.committed_at, NOW);
        assert_eq!(s.changes.len(), 1, "snapshots never merge tables");
        assert_eq!(s.author, "ducklake-migrate");
    }
    let e = &p.snapshots[2].extra_info;
    assert_eq!(e["format"], "iceberg");
    assert_eq!(e["table"], "db.zeta");
    assert_eq!(e["source_id"], "8000");
    assert_eq!(e["ref"], "main");
    assert_eq!(e["run_id"], uuid::Uuid::from_u128(42).to_string());
    assert_eq!(e["plan_id"], p.plan_id.to_string());
    assert_eq!(e["chunk"], 1);
    assert_eq!(e["chunks"], 3);
    assert_eq!(p.file_count(), 6);
    assert_eq!(p.created_at, NOW);
    assert_eq!(p.catalog_options["expire_older_than"], "14 days");

    let z = table(&p, "zeta");
    assert_eq!(z.route, Route::MetadataOnly);
    assert_eq!(z.path.as_str(), "s3://b/wh/zeta/");
    assert_eq!(z.options["auto_compact"], "false");
    assert_eq!(z.options["rewrite_delete_threshold"], "1.000000");
    assert_eq!(z.source_watermark.as_deref(), Some("8000"));
    let f = &p.snapshots[1].changes[0].files_added[0];
    assert_eq!(f.name_map, None);
    assert_eq!(f.partition_spec, None);
    assert_eq!(f.column_stats[&1].max, Some(Value::Int(10)));
    assert_eq!(f.column_stats[&2].null_count, Some(1));

    // Serialisable for plan review / resume.
    let j = serde_json::to_string(&p).unwrap();
    let back: MigrationPlan = serde_json::from_str(&j).unwrap();
    assert_eq!(back, p);
}

#[test]
fn table_uuid_is_deterministic() {
    let a = simple_table("t");
    let p1 = run(vec![input(a.clone(), "s", "t")]);
    let p2 = run(vec![input(a.clone(), "s", "t")]);
    assert_eq!(p1.tables[0].table_uuid, p2.tables[0].table_uuid);
    assert_eq!(p1.tables[0].table_uuid.get_version_num(), 5);
    let mut b = a.clone();
    b.source_uuid = None;
    let mut c = b.clone();
    c.locator.location = url("s3://b/wh/t/");
    assert_eq!(table_uuid(&b), table_uuid(&c), "trailing slash doesn't matter");
    assert_ne!(table_uuid(&a), table_uuid(&b));
}

#[test]
fn empty_table_gets_one_create_snapshot() {
    let p = run(vec![input(simple_table("e"), "s", "e")]);
    assert_eq!(p.snapshots.len(), 1);
    assert!(p.snapshots[0].changes[0].create_table);
    assert!(p.snapshots[0].changes[0].files_added.is_empty());
}

/// Regression: two tables committed in the same millisecond stay separate
/// snapshots (iceberg_to_ducklake keyed snapshots by timestamp).
#[test]
fn same_millisecond_tables_stay_separate_snapshots() {
    let p = run(vec![
        input(table_with_files("a", 1), "s", "a"),
        input(table_with_files("b", 1), "s", "b"),
    ]);
    assert_eq!(p.snapshots.len(), 2);
    assert_eq!(p.snapshots[0].committed_at, p.snapshots[1].committed_at);
    assert_ne!(p.snapshots[0].changes[0].table, p.snapshots[1].changes[0].table);
}

/// Regression: DuckLakeColumn::operator== compared column_id to
/// column_order; identity here is the column id, whatever the order.
#[test]
fn column_identity_is_by_id_not_order() {
    let mut t = simple_table("t");
    t.schemas.insert(
        dlm_model::schema::SchemaId(1),
        schema(
            1,
            vec![
                Field::new(2, "name", DataType::String, true),
                Field::new(3, "added", DataType::Boolean, true),
                Field::new(1, "id", DataType::Int64, false),
            ],
        ),
    );
    t.current_schema = dlm_model::schema::SchemaId(1);
    let p = run(vec![input(t, "s", "t")]);
    let tp = &p.tables[0];
    let ids: Vec<i64> = tp.columns.iter().map(|c| c.column_id).collect();
    assert_eq!(ids, vec![2, 3, 1]);
    assert!(tp.reserved_columns.is_empty(), "reordering drops nothing");
    assert!(p.report.warnings.is_empty(), "{:?}", p.report.warnings);
}

/// Regression: AddTable compared a column to itself, so type changes were
/// never seen. The plan carries the current type, reports the change, and
/// reserves dropped ids.
#[test]
fn type_change_across_schemas_is_detected() {
    let mut t = simple_table("t");
    t.schemas.insert(
        dlm_model::schema::SchemaId(0),
        schema(
            0,
            vec![
                Field::new(1, "id", DataType::Int32, false),
                Field::new(2, "name", DataType::String, true),
                Field::new(
                    4,
                    "old",
                    DataType::Struct {
                        fields: vec![Field::new(5, "inner", DataType::Int32, true)],
                    },
                    true,
                ),
            ],
        ),
    );
    t.schemas.insert(
        dlm_model::schema::SchemaId(1),
        schema(
            1,
            vec![
                Field::new(1, "id", DataType::Int64, false),
                Field::new(2, "name", DataType::String, true),
            ],
        ),
    );
    t.current_schema = dlm_model::schema::SchemaId(1);
    let p = run(vec![input(t, "s", "t")]);
    let tp = &p.tables[0];
    assert_eq!(tp.columns[0].ty, DataType::Int64);
    let reserved: Vec<i64> = tp.reserved_columns.iter().map(|c| c.column_id).collect();
    assert_eq!(reserved, vec![4, 5]);
    assert!(
        p.report
            .warnings
            .iter()
            .any(|w| w.contains("'id'") && w.contains("int32") && w.contains("int64")),
        "{:?}",
        p.report.warnings
    );
}

#[test]
fn nested_columns_use_ducklake_child_names() {
    let p = run(vec![input(nested_table(), "s", "n")]);
    let cols = &p.tables[0].columns;
    let tags = cols.iter().find(|c| c.name == "tags").unwrap();
    assert_eq!(tags.children.len(), 1);
    assert_eq!(tags.children[0].name, "element");
    assert_eq!(tags.children[0].column_id, 5);
    let m = cols.iter().find(|c| c.name == "m").unwrap();
    let names: Vec<&str> = m.children.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["key", "value"]);
    let pts = cols.iter().find(|c| c.name == "pts").unwrap();
    assert_eq!(pts.children[0].name, "element");
    assert_eq!(pts.children[0].children[0].name, "px");
    assert_eq!(pts.children[0].children[0].column_id, 11);
}

/// Regression: spec ids in arbitrary order (2 then 0), multiple specs live,
/// truncate dropped with source positions remapped.
#[test]
fn multiple_partition_specs_by_id() {
    let mut t = simple_table("p");
    let pf = |src, name: &str, tr| PartitionField {
        source_field: dlm_model::schema::FieldId(src),
        partition_field_id: 1000,
        name: name.into(),
        transform: tr,
    };
    t.specs.insert(
        SpecId(2),
        PartitionSpec {
            id: SpecId(2),
            fields: vec![
                pf(2, "name_t", Transform::Truncate(2)),
                pf(1, "id", Transform::Identity),
            ],
        },
    );
    t.specs.insert(
        SpecId(0),
        PartitionSpec {
            id: SpecId(0),
            fields: vec![pf(1, "id_b", Transform::Bucket(8))],
        },
    );
    t.default_spec = SpecId(0);
    let mut f1 = data_file("s3://b/wh/p/data/a.parquet", 5);
    f1.spec = SpecId(2);
    f1.partition = vec![Value::String("ab".into()), Value::Int(1)];
    let mut f2 = data_file("s3://b/wh/p/data/b.parquet", 5);
    f2.spec = SpecId(0);
    f2.partition = vec![Value::Int(3)];
    t.commits[0].files_added = vec![f1, f2];
    let p = run(vec![input(t, "s", "p")]);
    let tp = &p.tables[0];
    assert_eq!(tp.route, Route::MetadataOnly);
    assert_eq!(tp.partition_specs.len(), 2);
    assert_eq!(tp.partition_specs[0].source_spec, SpecId(2));
    assert_eq!(tp.partition_specs[0].fields.len(), 1);
    assert_eq!(tp.partition_specs[0].fields[0].source_position, 1);
    assert_eq!(tp.partition_specs[1].source_spec, SpecId(0));
    let files = &p.snapshots[0].changes[0].files_added;
    assert_eq!(files[0].partition_spec, Some(0));
    assert_eq!(files[1].partition_spec, Some(1));
    assert!(p.report.warnings.iter().any(|w| w.contains("truncate[2]")));
    // Partition columns always keep bounds: skip list can't remove id.
}

#[test]
fn partition_arity_mismatch_refuses() {
    let mut t = table_with_files("p", 1);
    t.commits[0].files_added[0].partition = vec![Value::Int(1)];
    let p = run(vec![input(t, "s", "p")]);
    assert!(matches!(&p.tables[0].route, Route::Refuse(r) if r.contains("partition tuple")));
}

#[test]
fn files_without_field_ids_use_fallback_name_map() {
    let mut t = table_with_files("f", 3);
    t.fallback_name_map = Some(simple_name_map("id"));
    let mut inp = input(t.clone(), "s", "f");
    for f in &t.commits[0].files_added[..2] {
        inp.footers.get_mut(&f.key).unwrap().has_field_ids = false;
        for c in &mut inp.footers.get_mut(&f.key).unwrap().columns {
            c.field_id = None;
        }
    }
    let p = run(vec![inp.clone()]);
    let tp = &p.tables[0];
    assert_eq!(tp.name_maps.len(), 1);
    let files = &p.snapshots[0].changes[0].files_added;
    assert_eq!(files[0].name_map, Some(0));
    assert_eq!(files[1].name_map, Some(0));
    assert_eq!(files[2].name_map, None);
    assert_eq!(
        files[0].column_stats[&1].max,
        Some(Value::Int(10)),
        "stats via name map"
    );

    let mut no_fallback = inp;
    no_fallback.table.fallback_name_map = None;
    let p = run(vec![no_fallback]);
    assert!(matches!(&p.tables[0].route, Route::Refuse(r) if r.contains("no Parquet field ids")));
    assert!(p.snapshots.is_empty());
}

#[test]
fn by_name_maps_are_shared_per_table() {
    let mut t = table_with_files("n", 3);
    t.commits[0].files_added[0].binding = ColumnBinding::ByName(simple_name_map("id"));
    t.commits[0].files_added[1].binding = ColumnBinding::ByName(simple_name_map("id"));
    t.commits[0].files_added[2].binding = ColumnBinding::ByName(simple_name_map("ident"));
    let p = run(vec![input(t, "s", "n")]);
    let tp = &p.tables[0];
    assert_eq!(tp.name_maps.len(), 2);
    let ids: Vec<Option<u32>> = p.snapshots[0].changes[0]
        .files_added
        .iter()
        .map(|f| f.name_map)
        .collect();
    assert_eq!(ids, vec![Some(0), Some(0), Some(1)]);
}

#[test]
fn record_count_mismatch_refuses_only_that_table() {
    let bad = table_with_files("bad", 1);
    let mut inp = input(bad.clone(), "s", "bad");
    inp.footers
        .get_mut(&bad.commits[0].files_added[0].key)
        .unwrap()
        .num_rows = 11;
    let p = run(vec![inp, input(table_with_files("good", 1), "s", "good")]);
    assert!(matches!(&table(&p, "bad").route, Route::Refuse(r) if r.contains("footer has 11 rows")));
    assert_eq!(table(&p, "good").route, Route::MetadataOnly);
    assert_eq!(p.snapshots.len(), 1);
    assert_eq!(p.snapshots[0].changes[0].table, table(&p, "good").key);
}

#[test]
fn missing_footer_refuses() {
    let t = table_with_files("m", 1);
    let mut inp = input(t, "s", "m");
    inp.footers.clear();
    let p = run(vec![inp]);
    assert!(matches!(&p.tables[0].route, Route::Refuse(r) if r.contains("no Parquet footer")));
}

#[test]
fn blockers_route_and_report() {
    let mut warn_only = table_with_files("w", 1);
    warn_only
        .blockers
        .push(Blocker::table(BlockerKind::LostFeature, "row lineage is not migrated"));
    let mut orc = table_with_files("o", 1);
    orc.blockers
        .push(Blocker::table(BlockerKind::NonParquetFiles, "2 ORC files"));
    orc.commits[0].files_added[0].format = FileFormat::Orc;
    let mut mor = table_with_files("h", 1);
    mor.blockers.push(Blocker::table(BlockerKind::MorLogs, "3 slices"));
    let p = run(vec![
        input(warn_only, "s", "w"),
        input(orc, "s", "o"),
        input(mor, "s", "h"),
    ]);
    assert_eq!(table(&p, "w").route, Route::MetadataOnly);
    assert!(p.report.warnings.iter().any(|w| w.contains("row lineage")));
    assert!(matches!(&table(&p, "o").route, Route::Refuse(r) if r.contains("milestone 2") && r.contains("ORC")));
    assert!(matches!(&table(&p, "h").route, Route::Refuse(r) if r.contains("MOR")));
    assert_eq!(p.report.blockers.len(), 3);
    assert_eq!(p.snapshots.len(), 1);
}

#[test]
fn unsupported_live_type_refuses() {
    let mut t = simple_table("u");
    t.schemas.get_mut(&t.current_schema).unwrap().fields.push(Field::new(
        3,
        "weird",
        DataType::Unsupported {
            name: "interval_ym".into(),
        },
        true,
    ));
    let p = run(vec![input(t, "s", "u")]);
    assert!(matches!(&p.tables[0].route, Route::Refuse(r) if r.contains("interval_ym")));
}

#[test]
fn existing_and_duplicate_targets_refuse() {
    let mut u = usage();
    u.existing_tables = vec!["s.taken".into()];
    let p = plan(
        vec![
            input(simple_table("taken"), "s", "taken"),
            input(simple_table("x1"), "s", "dup"),
            input(simple_table("x2"), "s", "dup"),
        ],
        &features(),
        &u,
        &opts(),
    )
    .unwrap();
    assert!(matches!(&table(&p, "taken").route, Route::Refuse(r) if r.contains("already exists")));
    let dups: Vec<&TablePlan> = p.tables.iter().filter(|t| t.target_table == "dup").collect();
    assert_eq!(dups[0].route, Route::MetadataOnly);
    assert!(matches!(&dups[1].route, Route::Refuse(r) if r.contains("already targets")));
}

#[test]
fn caps_refuse_the_plan() {
    let mut o = opts();
    o.caps.max_live_files_per_table = 2;
    let e = plan(
        vec![input(table_with_files("big", 3), "s", "big")],
        &features(),
        &usage(),
        &o,
    )
    .unwrap_err();
    assert!(e.to_string().contains("max_live_files_per_table (s.big)"), "{e}");

    let mut o = opts();
    o.caps.max_table_column_stats_rows = 10;
    let mut u = usage();
    u.table_column_stats_rows = 9;
    let e = plan(vec![input(simple_table("t"), "s", "t")], &features(), &u, &o).unwrap_err();
    assert!(e.to_string().contains("9 existing + 2 planned"), "{e}");

    let mut o = opts();
    o.caps.max_snapshots = 3;
    o.caps.import_chunk_files = 1;
    let mut u = usage();
    u.snapshots = 1;
    assert!(matches!(
        plan(vec![input(table_with_files("c", 3), "s", "c")], &features(), &u, &o),
        Err(DlmError::CapExceeded(_))
    ));

    let mut u = usage();
    u.has_catalog_indexes = false;
    assert!(matches!(
        plan(vec![input(simple_table("t"), "s", "t")], &features(), &u, &opts()),
        Err(DlmError::CapExceeded(_))
    ));
    let mut o = opts();
    o.allow_missing_indexes = true;
    plan(vec![input(simple_table("t"), "s", "t")], &features(), &u, &o).unwrap();
}

#[test]
fn refused_tables_do_not_count_against_caps() {
    let mut o = opts();
    o.caps.max_live_files_per_table = 2;
    let mut t = table_with_files("big", 3);
    t.blockers
        .push(Blocker::table(BlockerKind::Encrypted, "key_metadata set"));
    let p = plan(vec![input(t, "s", "big")], &features(), &usage(), &o).unwrap();
    assert!(matches!(p.tables[0].route, Route::Refuse(_)));
}

#[test]
fn deletes_land_in_the_chunk_of_their_target() {
    let mut t = table_with_files("d", 3);
    let mut set = roaring::RoaringTreemap::new();
    set.insert(1);
    set.insert(4);
    let target = t.commits[0].files_added[2].key.clone();
    t.commits[0].deletes = vec![DeleteChange::Positions {
        target: target.clone(),
        source: PositionSource::Materialized(PositionSet(set)),
        cardinality: 2,
    }];
    let mut o = opts();
    o.caps.import_chunk_files = 2;
    let p = plan(vec![input(t, "s", "d")], &features(), &usage(), &o).unwrap();
    assert_eq!(p.snapshots.len(), 2);
    assert!(p.snapshots[0].changes[0].deletes.is_empty());
    let d = &p.snapshots[1].changes[0].deletes;
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].target, target);
    assert_eq!(d[0].expected_cardinality, Some(2));
    assert_eq!(d[0].target_record_count, 10);
}

#[test]
fn unresolved_position_file_fails_the_plan_and_equality_refuses() {
    let mut t = table_with_files("d", 1);
    t.commits[0].deletes = vec![DeleteChange::PositionFile {
        file: url("s3://b/wh/d/data/del.parquet"),
        file_size: 10,
        record_count: 1,
        sequence_number: 3,
        referenced_data_file: None,
    }];
    assert!(matches!(
        plan(vec![input(t.clone(), "s", "d")], &features(), &usage(), &opts()),
        Err(DlmError::Invariant(_))
    ));
    t.commits[0].deletes = vec![DeleteChange::Equality {
        file: url("s3://b/wh/d/data/eq.parquet"),
        file_size: 10,
        record_count: 1,
        equality_ids: vec![dlm_model::schema::FieldId(1)],
        sequence_number: 3,
        scope: PartitionScope::Global,
    }];
    let p = run(vec![input(t, "s", "d")]);
    assert!(matches!(&p.tables[0].route, Route::Refuse(r) if r.contains("milestone 4")));
}

#[test]
fn stats_cap_sets_skip_option_and_strips_bounds() {
    let mut o = opts();
    o.caps.max_stats_columns_per_file = 1;
    let p = plan(
        vec![input(table_with_files("s", 1), "s", "s")],
        &features(),
        &usage(),
        &o,
    )
    .unwrap();
    assert_eq!(p.tables[0].options["skip_stats_columns"], "2");
    let f = &p.snapshots[0].changes[0].files_added[0];
    assert!(f.column_stats[&1].max.is_some());
    assert!(f.column_stats[&2].max.is_none());
    assert_eq!(f.column_stats[&2].null_count, Some(1));
    assert!(p.report.warnings.iter().any(|w| w.contains("count-only")));

    let mut o = opts();
    o.skip_stats_columns = Some(vec!["id".into()]);
    let p = plan(
        vec![input(table_with_files("s", 1), "s", "s")],
        &features(),
        &usage(),
        &o,
    )
    .unwrap();
    assert_eq!(p.tables[0].options["skip_stats_columns"], "1");
}

#[test]
fn stats_disagreement_warns_with_file_name() {
    let mut t = table_with_files("x", 1);
    let mut src = dlm_model::footer::FileStats::default();
    src.columns.insert(
        dlm_model::schema::FieldId(2),
        dlm_model::footer::ColumnStats {
            null_count: Some(7),
            ..Default::default()
        },
    );
    t.commits[0].files_added[0].stats = Some(src);
    let p = run(vec![input(t, "s", "x")]);
    assert_eq!(p.tables[0].route, Route::MetadataOnly);
    assert!(
        p.report
            .warnings
            .iter()
            .any(|w| w.contains("s3://b/wh/x/data/f0.parquet") && w.contains("null_count")),
        "{:?}",
        p.report.warnings
    );
}

fn hist_commit(id: &str, millis: i64, schema: i64, files: Vec<DataFile>) -> Commit {
    let mut c = latest_commit(files, vec![]);
    c.source_id = id.into();
    c.committed_at = TimestampMicros::from_millis(millis);
    c.schema = dlm_model::schema::SchemaId(schema);
    c.operation = OpKind::Append;
    c
}

/// `h`: base (f0), +f1 under schema 1 (adds `extra`), delete f0{0}, then
/// f0 replaced by f2 under schema 2 (drops `name`, renames `extra`).
fn history_table(name: &str, t0: i64) -> SourceTable {
    let mut t = simple_table(name);
    let root = format!("s3://b/wh/{name}/data");
    let f = |i: usize| data_file(&format!("{root}/f{i}.parquet"), 10);
    t.schemas.insert(
        dlm_model::schema::SchemaId(1),
        schema(
            1,
            vec![
                Field::new(1, "id", DataType::Int64, false),
                Field::new(2, "name", DataType::String, true),
                Field::new(3, "extra", DataType::Int32, true),
            ],
        ),
    );
    t.schemas.insert(
        dlm_model::schema::SchemaId(2),
        schema(
            2,
            vec![
                Field::new(1, "id", DataType::Int64, false),
                Field::new(3, "extra2", DataType::Int64, true),
            ],
        ),
    );
    t.current_schema = dlm_model::schema::SchemaId(2);
    let c0 = hist_commit("100", t0, 0, vec![f(0)]);
    let c1 = hist_commit("101", t0 + 1000, 1, vec![f(1)]);
    let mut c2 = hist_commit("102", t0 + 2000, 1, vec![]);
    c2.operation = OpKind::Delete;
    c2.deletes.push(DeleteChange::Positions {
        target: f(0).key,
        source: PositionSource::Materialized(PositionSet([0u64].into_iter().collect())),
        cardinality: 1,
    });
    let mut c3 = hist_commit("103", t0 + 3000, 2, vec![f(2)]);
    c3.files_removed.push(f(0).key);
    t.commits = vec![c0, c1, c2, c3];
    t.refs = vec![
        SourceRef {
            name: "main".into(),
            kind: RefKind::Main,
            source_id: "103".into(),
            max_ref_age_ms: None,
        },
        SourceRef {
            name: "v1".into(),
            kind: RefKind::Tag,
            source_id: "101".into(),
            max_ref_age_ms: None,
        },
        SourceRef {
            name: "dev".into(),
            kind: RefKind::Branch,
            source_id: "999".into(),
            max_ref_age_ms: None,
        },
    ];
    t
}

fn history_opts(p: HistoryPolicy) -> PlannerOptions {
    let mut o = opts();
    o.history = p;
    o
}

#[test]
fn full_history_replays_commits_with_schema_changes_and_cumulative_deletes() {
    let o = history_opts(HistoryPolicy::Full);
    let p = plan(
        vec![input(history_table("h", 1_700_000_000_000), "s", "h")],
        &features(),
        &usage(),
        &o,
    )
    .unwrap();
    assert_eq!(p.tables[0].route, Route::MetadataOnly, "{:?}", p.tables[0].route);
    assert_eq!(p.snapshots.len(), 4);
    let ch: Vec<&TableChange> = p.snapshots.iter().map(|s| &s.changes[0]).collect();
    assert!(ch[0].create_table);
    let names = |c: &TableChange| {
        c.columns
            .as_ref()
            .map(|cols| cols.iter().map(|c| c.name.clone()).collect::<Vec<_>>())
    };
    assert_eq!(names(ch[0]), Some(vec!["id".into(), "name".into()]));
    assert_eq!(names(ch[1]), Some(vec!["id".into(), "name".into(), "extra".into()]));
    assert_eq!(names(ch[2]), None, "same schema: no column change");
    assert_eq!(names(ch[3]), Some(vec!["id".into(), "extra2".into()]));
    assert_eq!(ch[2].deletes.len(), 1);
    assert_eq!(ch[3].files_ended.len(), 1);
    assert_eq!(ch[3].files_added.len(), 1);
    // Source times and ids.
    assert_eq!(
        p.snapshots[1].committed_at,
        TimestampMicros::from_millis(1_700_000_001_000)
    );
    let e = &p.snapshots[3].extra_info;
    assert_eq!(e["source_id"], "103");
    assert_eq!(e["policy"], "full");
    assert_eq!(p.snapshots[0].extra_info["base_state"], true);
    assert_eq!(p.snapshots[1].extra_info["refs"], serde_json::json!(["v1"]));
    // Refs: both non-main refs reported, all kept on the table.
    assert_eq!(p.tables[0].refs.len(), 3);
    assert_eq!(p.report.dropped_refs.len(), 2);
    assert!(
        p.report.dropped_refs[1].2.contains("not migrated"),
        "{:?}",
        p.report.dropped_refs
    );
    assert_eq!(p.tables[0].source_watermark.as_deref(), Some("103"));
    // Dropped column `name` (2) is reserved; renamed `extra` (3) is live.
    assert_eq!(
        p.tables[0]
            .reserved_columns
            .iter()
            .map(|c| c.column_id)
            .collect::<Vec<_>>(),
        vec![2]
    );
    // Files of later commits need footers too.
    assert_eq!(footer_files(&history_table("h", 0)).len(), 3);
}

#[test]
fn two_tables_merge_by_time_and_same_millisecond_stays_separate() {
    let o = history_opts(HistoryPolicy::Full);
    let a = history_table("a", 1_700_000_000_000);
    let b = history_table("b", 1_700_000_000_500);
    let mut c = history_table("c", 1_700_000_000_000);
    c.commits.truncate(1);
    // c's current schema (2) differs from its only commit's (0): a
    // schema-only change follows at the same time.
    let p = plan(
        vec![input(b, "s", "b"), input(a, "s", "a"), input(c, "s", "c")],
        &features(),
        &usage(),
        &o,
    )
    .unwrap();
    let order: Vec<(String, String)> = p
        .snapshots
        .iter()
        .map(|s| {
            (
                p.tables[s.changes[0].table.0 as usize].target_table.clone(),
                s.changes[0].source_id.clone(),
            )
        })
        .collect();
    let want: Vec<(String, String)> = [
        ("a", "100"),
        ("c", "100"),
        ("c", "100"),
        ("b", "100"),
        ("a", "101"),
        ("b", "101"),
        ("a", "102"),
        ("b", "102"),
        ("a", "103"),
        ("b", "103"),
    ]
    .iter()
    .map(|(t, s)| (t.to_string(), s.to_string()))
    .collect();
    assert_eq!(order, want);
}

#[test]
fn squash_and_last_policies() {
    // Hourly squash: all four commits fall in one hour.
    let o = history_opts(HistoryPolicy::Squash(3_600_000_000));
    let p = plan(
        vec![input(history_table("h", 1_700_000_000_000), "s", "h")],
        &features(),
        &usage(),
        &o,
    )
    .unwrap();
    assert_eq!(p.snapshots.len(), 1);
    let c = &p.snapshots[0].changes[0];
    assert_eq!(c.files_added.len(), 2, "f1 and f2; f0 came and went");
    assert!(c.deletes.is_empty());
    assert_eq!(
        p.snapshots[0].extra_info["source_ids"],
        serde_json::json!(["100", "101", "102", "103"])
    );
    assert_eq!(p.snapshots[0].extra_info["policy"], "squash:1h");
    // last:2 folds the first three commits into the base.
    let o = history_opts(HistoryPolicy::Last(2));
    let p = plan(
        vec![input(history_table("h", 1_700_000_000_000), "s", "h")],
        &features(),
        &usage(),
        &o,
    )
    .unwrap();
    assert_eq!(p.snapshots.len(), 2);
    assert_eq!(p.snapshots[0].changes[0].files_added.len(), 2);
    assert_eq!(p.snapshots[0].changes[0].deletes.len(), 1);
    assert_eq!(p.snapshots[0].changes[0].source_id, "102");
    // A zero interval is refused.
    let o = history_opts(HistoryPolicy::Squash(0));
    assert!(matches!(
        plan(vec![], &features(), &usage(), &o),
        Err(DlmError::Config(_))
    ));
}

#[test]
fn history_snapshots_count_against_the_cap() {
    let mut o = history_opts(HistoryPolicy::Full);
    o.caps.max_snapshots = 3;
    let e = plan(
        vec![input(history_table("h", 1_700_000_000_000), "s", "h")],
        &features(),
        &usage(),
        &o,
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("max_snapshots: 0 existing + 4 planned = 4 > cap 3"), "{e}");
}

#[test]
fn missing_num_records_take_the_footer_row_count() {
    let mut t = table_with_files("d", 2);
    let inp = input(t.clone(), "s", "d");
    for f in &mut t.commits[0].files_added {
        f.record_count = 0;
    }
    // Without the reader's marker a mismatch still refuses.
    let p = run(vec![PlannerInput {
        table: t.clone(),
        ..inp.clone()
    }]);
    assert!(matches!(&p.tables[0].route, Route::Refuse(r) if r.contains("footer has 10 rows")));
    t.commits[0]
        .summary
        .insert("dlm.files_missing_num_records".into(), "2".into());
    let p = run(vec![PlannerInput { table: t, ..inp }]);
    assert_eq!(p.tables[0].route, Route::MetadataOnly, "{:?}", p.tables[0].route);
    assert_eq!(p.snapshots[0].changes[0].files_added[0].file.record_count, 10);
}

#[test]
fn latest_reports_non_main_refs() {
    let mut t = simple_table("r");
    t.refs.push(SourceRef {
        name: "audit".into(),
        kind: RefKind::Tag,
        source_id: "8000".into(),
        max_ref_age_ms: Some(5),
    });
    let p = run(vec![input(t, "s", "r")]);
    assert_eq!(p.report.dropped_refs.len(), 1);
    assert_eq!(p.snapshots[0].extra_info["refs"], serde_json::json!(["audit"]));
}

#[test]
fn several_commits_under_latest_refuse() {
    let mut t = simple_table("c");
    t.commits.push(latest_commit(vec![], vec![]));
    let p = run(vec![input(t, "s", "c")]);
    assert!(matches!(&p.tables[0].route, Route::Refuse(r) if r.contains("one latest-state commit")));
}

#[test]
fn rewrite_option_routes_rewritable_tables() {
    let mut orc = table_with_files("o", 2);
    orc.blockers
        .push(Blocker::table(BlockerKind::NonParquetFiles, "2 ORC files"));
    for f in &mut orc.commits[0].files_added {
        f.format = FileFormat::Orc;
    }
    let mut eq = table_with_files("e", 1);
    eq.commits[0].deletes = vec![DeleteChange::Equality {
        file: url("s3://b/wh/e/data/eq.parquet"),
        file_size: 10,
        record_count: 1,
        equality_ids: vec![dlm_model::schema::FieldId(1)],
        sequence_number: 3,
        scope: PartitionScope::Global,
    }];
    let mut weird = table_with_files("w", 1);
    weird
        .blockers
        .push(Blocker::table(BlockerKind::NonParquetFiles, "avro"));
    weird
        .schemas
        .get_mut(&weird.current_schema)
        .unwrap()
        .fields
        .push(Field::new(
            3,
            "weird",
            DataType::Unsupported {
                name: "interval_ym".into(),
            },
            true,
        ));
    let plain = table_with_files("p", 1);
    let inputs = || {
        vec![
            input(orc.clone(), "s", "o"),
            input(eq.clone(), "s", "e"),
            input(weird.clone(), "s", "w"),
            input(plain.clone(), "s", "p"),
        ]
    };

    // Off (default): refused, with the reason.
    let p = run(inputs());
    assert!(matches!(&table(&p, "o").route, Route::Refuse(r) if r.contains("ORC")));
    assert!(matches!(&table(&p, "e").route, Route::Refuse(r) if r.contains("milestone 4")));

    // On: routed, specs kept, no planned snapshots for rewrite tables.
    let mut o = opts();
    o.rewrite = true;
    let p = plan(inputs(), &features(), &usage(), &o).unwrap();
    let ot = table(&p, "o");
    assert!(
        matches!(&ot.route, Route::Rewrite(RewriteReason::NonParquet(_))),
        "{:?}",
        ot.route
    );
    assert!(!ot.columns.is_empty());
    assert!(matches!(
        &table(&p, "e").route,
        Route::Rewrite(RewriteReason::KeyBasedDeletes(r)) if r.contains("equality")
    ));
    // A type DuckLake can't store refuses even with rewrites on.
    assert!(matches!(&table(&p, "w").route, Route::Refuse(r) if r.contains("interval_ym")));
    assert_eq!(table(&p, "p").route, Route::MetadataOnly);
    let keys: Vec<TableKey> = p
        .snapshots
        .iter()
        .flat_map(|s| s.changes.iter().map(|c| c.table))
        .collect();
    assert_eq!(keys, vec![table(&p, "p").key]);
    assert!(p.report.warnings.iter().any(|w| w.contains("routed to rewrite")));
}

#[test]
fn history_rewrite_routing_plans_no_snapshots() {
    // `e`: a later commit carries an unresolved equality delete; `k`: an
    // ORC file in history; `h`: a plain history table.
    let mut e = history_table("e", 1_700_000_000_000);
    e.commits[2].deletes = vec![DeleteChange::Equality {
        file: url("s3://b/wh/e/data/eq.parquet"),
        file_size: 10,
        record_count: 1,
        equality_ids: vec![dlm_model::schema::FieldId(1)],
        sequence_number: 3,
        scope: PartitionScope::Global,
    }];
    let mut k = history_table("k", 1_700_000_000_000);
    k.commits[1].files_added[0].format = FileFormat::Orc;
    let h = history_table("h", 1_700_000_000_000);
    let inputs = || {
        vec![
            input(e.clone(), "s", "e"),
            input(k.clone(), "s", "k"),
            input(h.clone(), "s", "h"),
        ]
    };

    // Off: refused with the reason; `h` replays as usual.
    let o = history_opts(HistoryPolicy::Full);
    let p = plan(inputs(), &features(), &usage(), &o).unwrap();
    assert!(matches!(&table(&p, "e").route, Route::Refuse(r) if r.contains("unresolved equality")));
    assert!(matches!(&table(&p, "k").route, Route::Refuse(r) if r.contains("Orc")));
    assert_eq!(table(&p, "h").route, Route::MetadataOnly);
    assert_eq!(p.snapshots.len(), 4);

    // On: both routed, specs kept, only `h` has snapshots.
    let mut o = o;
    o.rewrite = true;
    let p = plan(inputs(), &features(), &usage(), &o).unwrap();
    assert!(
        matches!(&table(&p, "e").route, Route::Rewrite(RewriteReason::KeyBasedDeletes(r)) if r.contains("equality")),
        "{:?}",
        table(&p, "e").route
    );
    assert!(matches!(
        &table(&p, "k").route,
        Route::Rewrite(RewriteReason::NonParquet(_))
    ));
    assert_eq!(table(&p, "k").partition_specs, table(&p, "h").partition_specs);
    let hk = table(&p, "h").key;
    assert_eq!(p.snapshots.len(), 4);
    assert!(p.snapshots.iter().all(|s| s.changes.iter().all(|c| c.table == hk)));
}
