//! Synthetic plans applied to SQLite and (with `DLM_TEST_PG`) Postgres
//! catalogs, checked row by row against what the DuckLake extension writes.

mod common;

use std::collections::BTreeMap;

use common::*;
use dlm_ducklake::{CatalogConnection, apply};
use dlm_model::plan::{PlannedPartitionField, PlannedPartitionSpec};
use dlm_model::schema::{DataType, FieldId};
use dlm_model::table::{ColumnBinding, NameMap, NameMapEntry, SpecId, Transform};
use dlm_model::value::Value;

macro_rules! both_backends {
    ($scenario:ident) => {
        mod $scenario {
            #[tokio::test]
            async fn sqlite() {
                super::$scenario(super::Backend::Sqlite).await;
            }
            #[tokio::test]
            async fn postgres() {
                super::$scenario(super::Backend::Postgres).await;
            }
        }
    };
}

both_backends!(nested_struct_list_map);
both_backends!(partitioned_table);
both_backends!(name_mapped_files);
both_backends!(deletes_and_next_row_id);
both_backends!(same_millisecond_snapshots);
both_backends!(column_identity_by_id);
both_backends!(resume_skips_committed);
both_backends!(bulk_insert_path);
both_backends!(refuses_unknown_spec);

async fn table_id(conn: &mut CatalogConnection, name: &str) -> String {
    scalar(
        conn,
        &format!("SELECT table_id FROM {{T:ducklake_table}} WHERE table_name = '{name}' AND end_snapshot IS NULL"),
    )
    .await
}

async fn nested_struct_list_map(backend: Backend) {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let root = src.join("nested");
    let f = root.join("data/f1.parquet");
    let footer = write_nested_file(&f);
    let columns = nested_columns();
    let mut t = table_plan(0, "sales", "nested", &root, columns);
    t.options.insert("auto_compact".into(), "false".into());
    let mut stats = BTreeMap::new();
    stats.insert(1, int_stats(2, 0, 1, 2));
    stats.insert(5, int_stats(2, 0, 10, 20));
    stats.insert(6, str_stats(2, "x", "y"));
    let mut c = change(0, true);
    c.files_added.push(planned_file(&f, footer.clone(), stats));
    let p = plan(&data, vec![t], vec![snapshot(0, 1_700_000_000_000, vec![c])]);

    let mut conn = CatalogConnection::open(config).await.unwrap();
    let report = apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    assert_eq!(report.committed.len(), 1);
    let tid = table_id(&mut conn, "nested").await;

    let cols = rows(
        &mut conn,
        &format!(
            "SELECT column_id, column_name, column_type, COALESCE(CAST(parent_column AS VARCHAR), 'NULL'), \
             begin_snapshot FROM {{T:ducklake_column}} WHERE table_id = {tid} ORDER BY column_id"
        ),
    )
    .await;
    let got: Vec<(String, String, String, String)> = cols
        .iter()
        .map(|r| (r[0].clone(), r[1].clone(), r[2].clone(), r[3].clone()))
        .collect();
    let want = [
        ("1", "id", "int64", "NULL"),
        ("2", "s", "struct", "NULL"),
        ("3", "l", "list", "NULL"),
        ("4", "m", "map", "NULL"),
        ("5", "a", "int32", "2"),
        ("6", "b", "varchar", "2"),
        ("7", "element", "int64", "3"),
        ("8", "key", "varchar", "4"),
        ("9", "value", "int64", "4"),
    ];
    let want: Vec<(String, String, String, String)> = want
        .iter()
        .map(|(a, b, c, d)| (a.to_string(), b.to_string(), c.to_string(), d.to_string()))
        .collect();
    assert_eq!(got, want);
    assert!(cols.iter().all(|r| r[4] == "1"), "all columns begin at snapshot 1");

    // Table row: source root with a trailing slash, absolute.
    let trow = rows(
        &mut conn,
        &format!(
            "SELECT path, CASE WHEN path_is_relative THEN 1 ELSE 0 END FROM {{T:ducklake_table}} WHERE table_id = {tid}"
        ),
    )
    .await;
    assert_eq!(trow[0], vec![format!("{}/", root.display()), "0".to_string()]);

    // Data file: relative to the table path, footer size, no mapping.
    let df = rows(
        &mut conn,
        &format!(
            "SELECT path, CASE WHEN path_is_relative THEN 1 ELSE 0 END, record_count, file_size_bytes, footer_size, \
             row_id_start, COALESCE(CAST(mapping_id AS VARCHAR), 'NULL'), row_group_count \
             FROM {{T:ducklake_data_file}} WHERE table_id = {tid}"
        ),
    )
    .await;
    assert_eq!(
        df[0],
        vec![
            "data/f1.parquet".to_string(),
            "1".into(),
            "2".into(),
            footer.file_size.to_string(),
            footer.footer_size.to_string(),
            "0".into(),
            "NULL".into(),
            "1".into()
        ]
    );

    // File stats as VARCHAR, value_count without nulls, exactness.
    let fs = rows(
        &mut conn,
        &format!(
            "SELECT column_id, value_count, null_count, min_value, max_value, \
             CASE WHEN min_is_exact THEN 1 ELSE 0 END, CASE WHEN max_is_exact THEN 1 ELSE 0 END \
             FROM {{T:ducklake_file_column_stats}} WHERE table_id = {tid} ORDER BY column_id"
        ),
    )
    .await;
    assert_eq!(fs.len(), 3);
    assert_eq!(fs[0], ["1", "2", "0", "1", "2", "1", "1"]);
    assert_eq!(fs[1], ["5", "2", "0", "10", "20", "1", "1"]);
    assert_eq!(fs[2], ["6", "2", "0", "x", "y", "1", "1"]);

    let ts = rows(
        &mut conn,
        &format!(
            "SELECT record_count, next_row_id, file_size_bytes FROM {{T:ducklake_table_stats}} WHERE table_id = {tid}"
        ),
    )
    .await;
    assert_eq!(ts[0], ["2", "2", &footer.file_size.to_string()]);
    let tcs = rows(
        &mut conn,
        &format!(
            "SELECT column_id, min_value, max_value FROM {{T:ducklake_table_column_stats}} \
             WHERE table_id = {tid} AND column_id IN (1, 6) ORDER BY column_id"
        ),
    )
    .await;
    assert_eq!(tcs, vec![vec!["1", "1", "2"], vec!["6", "x", "y"]]);

    // Snapshot and changes in the extension's vocabulary.
    let snap = rows(
        &mut conn,
        "SELECT s.snapshot_id, s.schema_version, c.changes_made, c.author, c.commit_message, c.commit_extra_info \
         FROM {T:ducklake_snapshot} s JOIN {T:ducklake_snapshot_changes} c ON c.snapshot_id = s.snapshot_id \
         WHERE s.snapshot_id = 1",
    )
    .await;
    assert_eq!(snap[0][1], "1");
    assert_eq!(
        snap[0][2],
        format!("created_schema:\"sales\",created_table:\"sales\".\"nested\",inserted_into_table:{tid}")
    );
    assert_eq!(snap[0][3], "ducklake-migrate");
    assert_eq!(snap[0][4], "commit 0");
    let extra: serde_json::Value = serde_json::from_str(&snap[0][5]).unwrap();
    assert_eq!(extra["plan_id"], p.plan_id.to_string());
    assert_eq!(extra["ordinal"], 0);
    assert_eq!(extra["format"], "iceberg");

    // Table option stored like ducklake_set_option at table scope.
    let opt = rows(
        &mut conn,
        &format!("SELECT key, value FROM {{T:ducklake_metadata}} WHERE scope = 'table' AND scope_id = {tid}"),
    )
    .await;
    assert_eq!(opt, vec![vec!["auto_compact", "false"]]);

    // Schema version row for the new table.
    assert_eq!(
        scalar(
            &mut conn,
            &format!(
                "SELECT count(*) FROM {{T:ducklake_schema_versions}} WHERE table_id = {tid} AND begin_snapshot = 1"
            )
        )
        .await,
        "1"
    );
}

async fn partitioned_table(backend: Backend) {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let root = src.join("events");
    let schema =
        "message schema { required int64 id = 1; required binary region (STRING) = 2; required int32 d (DATE) = 3; }";
    let mut files = Vec::new();
    for (i, (region, day)) in [("us", 19_723i32), ("eu", 19_724)].iter().enumerate() {
        let path = root.join(format!("data/region={region}/d_day={day}/f{i}.parquet"));
        let footer = write_parquet(
            &path,
            schema,
            2,
            vec![
                flat(Leaf::I64(vec![i as i64 * 2, i as i64 * 2 + 1])),
                flat(Leaf::Str(vec![region.to_string(); 2])),
                flat(Leaf::I32(vec![*day; 2])),
            ],
        );
        let mut pf = planned_file(&path, footer, BTreeMap::new());
        pf.partition_spec = Some(0);
        pf.file.partition = vec![Value::String(region.to_string()), Value::Int(*day as i64)];
        files.push(pf);
    }
    let mut t = table_plan(
        0,
        "main",
        "events",
        &root,
        vec![
            col(1, "id", DataType::Int64),
            col(2, "region", DataType::String),
            col(3, "d", DataType::Date),
        ],
    );
    t.partition_specs.push(PlannedPartitionSpec {
        index: 0,
        source_spec: SpecId(0),
        fields: vec![
            PlannedPartitionField {
                key_index: 0,
                column_id: 2,
                transform: Transform::Identity,
                source_position: 0,
            },
            PlannedPartitionField {
                key_index: 1,
                column_id: 3,
                transform: Transform::Day,
                source_position: 1,
            },
        ],
    });
    let mut c = change(0, true);
    c.files_added = files;
    let p = plan(&data, vec![t], vec![snapshot(0, 1_700_000_000_000, vec![c])]);
    let mut conn = CatalogConnection::open(config).await.unwrap();
    apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    let tid = table_id(&mut conn, "events").await;

    // "main" exists from the bootstrap: no created_schema entry.
    let changes = scalar(
        &mut conn,
        "SELECT changes_made FROM {T:ducklake_snapshot_changes} WHERE snapshot_id = 1",
    )
    .await;
    assert_eq!(
        changes,
        format!("created_table:\"main\".\"events\",inserted_into_table:{tid}")
    );
    let pid = scalar(
        &mut conn,
        &format!(
            "SELECT partition_id FROM {{T:ducklake_partition_info}} WHERE table_id = {tid} AND end_snapshot IS NULL"
        ),
    )
    .await;
    let pc = rows(
        &mut conn,
        &format!(
            "SELECT partition_key_index, column_id, transform FROM {{T:ducklake_partition_column}} \
             WHERE partition_id = {pid} ORDER BY partition_key_index"
        ),
    )
    .await;
    assert_eq!(pc, vec![vec!["0", "2", "identity"], vec!["1", "3", "epoch_day"]]);
    let pv = rows(
        &mut conn,
        &format!(
            "SELECT f.path, v.partition_key_index, v.partition_value FROM {{T:ducklake_file_partition_value}} v \
             JOIN {{T:ducklake_data_file}} f ON f.data_file_id = v.data_file_id \
             WHERE v.table_id = {tid} ORDER BY f.data_file_id, v.partition_key_index"
        ),
    )
    .await;
    assert_eq!(
        pv,
        vec![
            vec!["data/region=us/d_day=19723/f0.parquet", "0", "us"],
            vec!["data/region=us/d_day=19723/f0.parquet", "1", "19723"],
            vec!["data/region=eu/d_day=19724/f1.parquet", "0", "eu"],
            vec!["data/region=eu/d_day=19724/f1.parquet", "1", "19724"],
        ]
    );
    let fp = rows(
        &mut conn,
        &format!(
            "SELECT partition_id, row_id_start FROM {{T:ducklake_data_file}} WHERE table_id = {tid} ORDER BY data_file_id"
        ),
    )
    .await;
    assert_eq!(fp, vec![vec![pid.clone(), "0".into()], vec![pid, "2".into()]]);
}

async fn name_mapped_files(backend: Backend) {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let root = src.join("hive_t");
    let map = NameMap {
        entries: vec![
            NameMapEntry {
                source_name: "id".into(),
                field_id: FieldId(1),
                is_partition: false,
                children: Vec::new(),
            },
            NameMapEntry {
                source_name: "name".into(),
                field_id: FieldId(2),
                is_partition: false,
                children: Vec::new(),
            },
        ],
    };
    let mut t = table_plan(
        0,
        "main",
        "hive_t",
        &root,
        vec![col(1, "id", DataType::Int64), col(2, "name", DataType::String)],
    );
    t.name_maps.push(map.clone());
    let mut snaps = Vec::new();
    for i in 0..2u64 {
        let path = root.join(format!("part-{i}.parquet"));
        let mut footer = simple_file(&path, &[i as i64 * 10, i as i64 * 10 + 1], false);
        footer.has_field_ids = false;
        let mut pf = planned_file(&path, footer, BTreeMap::new());
        pf.name_map = Some(0);
        pf.file.binding = ColumnBinding::ByName(map.clone());
        let mut c = change(0, i == 0);
        c.files_added.push(pf);
        snaps.push(snapshot(i, 1_700_000_000_000 + i as i64, vec![c]));
    }
    let p = plan(&data, vec![t], snaps);
    let mut conn = CatalogConnection::open(config).await.unwrap();
    apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    let tid = table_id(&mut conn, "hive_t").await;

    let maps = rows(
        &mut conn,
        &format!("SELECT mapping_id, type FROM {{T:ducklake_column_mapping}} WHERE table_id = {tid}"),
    )
    .await;
    assert_eq!(maps.len(), 1, "identical name maps are shared");
    assert_eq!(maps[0][1], "map_by_name");
    let mid = maps[0][0].clone();
    let nm = rows(
        &mut conn,
        &format!(
            "SELECT column_id, source_name, target_field_id, COALESCE(CAST(parent_column AS VARCHAR), 'NULL'), \
             CASE WHEN is_partition THEN 1 ELSE 0 END FROM {{T:ducklake_name_mapping}} WHERE mapping_id = {mid} \
             ORDER BY column_id"
        ),
    )
    .await;
    assert_eq!(
        nm,
        vec![vec!["0", "id", "1", "NULL", "0"], vec!["1", "name", "2", "NULL", "0"]]
    );
    let df = rows(
        &mut conn,
        &format!(
            "SELECT mapping_id, row_id_start FROM {{T:ducklake_data_file}} WHERE table_id = {tid} ORDER BY data_file_id"
        ),
    )
    .await;
    assert_eq!(df, vec![vec![mid.clone(), "0".into()], vec![mid, "2".into()]]);
}

async fn deletes_and_next_row_id(backend: Backend) {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let root = src.join("t");
    let f1 = root.join("f1.parquet");
    let f2 = root.join("f2.parquet");
    let ft1 = simple_file(&f1, &[0, 1, 2, 3, 4], true);
    let ft2 = simple_file(&f2, &[5, 6, 7], true);
    let mut s1 = BTreeMap::new();
    s1.insert(1, int_stats(5, 0, 0, 4));
    let mut s2 = BTreeMap::new();
    s2.insert(1, int_stats(3, 0, 5, 7));
    let t = table_plan(
        0,
        "main",
        "t",
        &root,
        vec![col(1, "id", DataType::Int64), col(2, "name", DataType::String)],
    );
    let table_uuid = t.table_uuid;

    let mut c0 = change(0, true);
    c0.files_added.push(planned_file(&f1, ft1.clone(), s1));
    let mut c1 = change(0, false);
    c1.deletes.push(delete(&f1, &[1, 3], 5));
    let mut c2 = change(0, false);
    c2.deletes.push(delete(&f1, &[1, 3, 4], 5));
    let mut c3 = change(0, false);
    c3.files_added.push(planned_file(&f2, ft2.clone(), s2));
    let mut c4 = change(0, false);
    c4.files_ended.push(url(&f1));
    let p = plan(
        &data,
        vec![t],
        vec![
            snapshot(0, 1_000, vec![c0]),
            snapshot(1, 2_000, vec![c1]),
            snapshot(2, 3_000, vec![c2]),
            snapshot(3, 4_000, vec![c3]),
            snapshot(4, 5_000, vec![c4]),
        ],
    );
    let mut conn = CatalogConnection::open(config).await.unwrap();
    let report = apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    assert_eq!(report.committed.len(), 5);
    assert_eq!(report.committed[1].delete_files_written, 1);
    let tid = table_id(&mut conn, "t").await;

    let dels = rows(
        &mut conn,
        &format!(
            "SELECT path, CASE WHEN path_is_relative THEN 1 ELSE 0 END, delete_count, begin_snapshot, \
             COALESCE(CAST(end_snapshot AS VARCHAR), 'NULL'), format, footer_size \
             FROM {{T:ducklake_delete_file}} WHERE table_id = {tid} ORDER BY delete_file_id"
        ),
    )
    .await;
    assert_eq!(dels.len(), 2);
    let del_dir = format!("{}/__dlm_deletes/{table_uuid}/", data.display());
    for d in &dels {
        assert!(d[0].starts_with(&del_dir), "{} under {del_dir}", d[0]);
        assert!(std::path::Path::new(&d[0]).exists());
        assert_eq!(d[1], "0");
        assert_eq!(d[5], "parquet");
        assert_ne!(d[6], "NULL");
    }
    assert_eq!(&dels[0][2..5], ["2", "2", "3"], "first delete file ends when replaced");
    // The second delete file ends with its data file in snapshot 5.
    assert_eq!(&dels[1][2..5], ["3", "3", "5"]);

    // Regression: next_row_id is the sum of all record counts ever added,
    // never reduced by deletes or ended files.
    let df = rows(
        &mut conn,
        &format!(
            "SELECT path, row_id_start, begin_snapshot, COALESCE(CAST(end_snapshot AS VARCHAR), 'NULL') \
             FROM {{T:ducklake_data_file}} WHERE table_id = {tid} ORDER BY data_file_id"
        ),
    )
    .await;
    assert_eq!(
        df,
        vec![vec!["f1.parquet", "0", "1", "5"], vec!["f2.parquet", "5", "4", "NULL"]]
    );
    let ts = rows(
        &mut conn,
        &format!(
            "SELECT record_count, next_row_id, file_size_bytes FROM {{T:ducklake_table_stats}} WHERE table_id = {tid}"
        ),
    )
    .await;
    assert_eq!(ts[0], ["3", "8", &ft2.file_size.to_string()]);

    let ch = rows(
        &mut conn,
        "SELECT snapshot_id, changes_made FROM {T:ducklake_snapshot_changes} WHERE snapshot_id > 1 ORDER BY snapshot_id",
    )
    .await;
    assert_eq!(
        ch,
        vec![
            vec!["2".to_string(), format!("deleted_from_table:{tid}")],
            vec!["3".to_string(), format!("deleted_from_table:{tid}")],
            vec!["4".to_string(), format!("inserted_into_table:{tid}")],
            vec!["5".to_string(), format!("deleted_from_table:{tid}")],
        ]
    );
    // Id counters: file ids f1, del, del, f2 = 4; catalog ids: table only.
    let s = rows(
        &mut conn,
        "SELECT next_catalog_id, next_file_id, schema_version FROM {T:ducklake_snapshot} ORDER BY snapshot_id DESC",
    )
    .await;
    assert_eq!(s[0], ["2", "4", "1"]);
}

async fn same_millisecond_snapshots(backend: Backend) {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let root = src.join("t");
    let f1 = root.join("a.parquet");
    let f2 = root.join("b.parquet");
    let ft1 = simple_file(&f1, &[1], true);
    let ft2 = simple_file(&f2, &[2], true);
    let t = table_plan(
        0,
        "main",
        "t",
        &root,
        vec![col(1, "id", DataType::Int64), col(2, "name", DataType::String)],
    );
    let mut c0 = change(0, true);
    c0.files_added.push(planned_file(&f1, ft1, BTreeMap::new()));
    let mut c1 = change(0, false);
    c1.files_added.push(planned_file(&f2, ft2, BTreeMap::new()));
    let p = plan(
        &data,
        vec![t],
        vec![
            snapshot(0, 1_700_000_000_123, vec![c0]),
            snapshot(1, 1_700_000_000_123, vec![c1]),
        ],
    );
    let mut conn = CatalogConnection::open(config).await.unwrap();
    let report = apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    let ids: Vec<i64> = report.committed.iter().map(|c| c.snapshot_id).collect();
    assert_eq!(ids, vec![1, 2]);
    let snaps = rows(
        &mut conn,
        "SELECT s.snapshot_id, c.commit_message FROM {T:ducklake_snapshot} s \
         JOIN {T:ducklake_snapshot_changes} c ON c.snapshot_id = s.snapshot_id WHERE s.snapshot_id > 0 \
         ORDER BY s.snapshot_id",
    )
    .await;
    assert_eq!(snaps, vec![vec!["1", "commit 0"], vec!["2", "commit 1"]]);
    let df = rows(
        &mut conn,
        "SELECT begin_snapshot, row_id_start FROM {T:ducklake_data_file} ORDER BY data_file_id",
    )
    .await;
    assert_eq!(df, vec![vec!["1", "0"], vec!["2", "1"]]);
    // Times strictly increase with the id: the tie is broken by 1us, and
    // the empty bootstrap snapshot 0 moves back before the first commit.
    let times = rows(
        &mut conn,
        "SELECT CAST(snapshot_time AS VARCHAR) FROM {T:ducklake_snapshot} ORDER BY snapshot_id",
    )
    .await;
    assert_eq!(times[0][0], "2023-11-14 22:13:20.122999+00");
    assert_eq!(times[1][0], "2023-11-14 22:13:20.123+00");
    assert_eq!(times[2][0], "2023-11-14 22:13:20.123001+00");
}

async fn column_identity_by_id(backend: Backend) {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let root = src.join("t");
    let f = root.join("f.parquet");
    let footer = write_parquet(
        &f,
        "message schema { optional int64 b = 5; optional binary a (STRING) = 2; }",
        2,
        vec![
            leveled(Leaf::I64(vec![7, 9]), vec![1, 1], None),
            leveled(Leaf::Str(vec!["p".into(), "q".into()]), vec![1, 1], None),
        ],
    );
    let mut t = table_plan(
        0,
        "main",
        "t",
        &root,
        vec![col(5, "b", DataType::Int64), col(2, "a", DataType::String)],
    );
    t.reserved_columns.push(col(11, "dropped", DataType::Int32));
    let mut stats = BTreeMap::new();
    stats.insert(5, int_stats(2, 0, 7, 9));
    stats.insert(2, str_stats(2, "p", "q"));
    let mut c = change(0, true);
    c.files_added.push(planned_file(&f, footer, stats));
    let p = plan(&data, vec![t], vec![snapshot(0, 1_000, vec![c])]);
    let mut conn = CatalogConnection::open(config).await.unwrap();
    apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    let tid = table_id(&mut conn, "t").await;
    let cols = rows(
        &mut conn,
        &format!(
            "SELECT column_id, column_name, column_order, begin_snapshot, COALESCE(CAST(end_snapshot AS VARCHAR), 'NULL') \
             FROM {{T:ducklake_column}} WHERE table_id = {tid} ORDER BY column_id"
        ),
    )
    .await;
    assert_eq!(cols[0][..2], ["2", "a"]);
    assert_eq!(cols[1][..2], ["5", "b"]);
    assert_eq!(cols[2], ["11", "dropped", cols[2][2].as_str(), "1", "1"]);
    let order_a: i64 = cols[0][2].parse().unwrap();
    let order_b: i64 = cols[1][2].parse().unwrap();
    assert!(order_b < order_a, "b comes first in the table");
    let fs = rows(
        &mut conn,
        &format!(
            "SELECT s.column_id, c.column_name, s.min_value FROM {{T:ducklake_file_column_stats}} s \
             JOIN {{T:ducklake_column}} c ON c.table_id = s.table_id AND c.column_id = s.column_id \
             WHERE s.table_id = {tid} ORDER BY s.column_id"
        ),
    )
    .await;
    assert_eq!(fs, vec![vec!["2", "a", "p"], vec!["5", "b", "7"]]);
}

async fn resume_skips_committed(backend: Backend) {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let root = src.join("t");
    let t = table_plan(
        0,
        "main",
        "t",
        &root,
        vec![col(1, "id", DataType::Int64), col(2, "name", DataType::String)],
    );
    let mut snaps = Vec::new();
    for i in 0..3u64 {
        let f = root.join(format!("f{i}.parquet"));
        let ft = simple_file(&f, &[i as i64], true);
        let mut c = change(0, i == 0);
        c.files_added.push(planned_file(&f, ft, BTreeMap::new()));
        snaps.push(snapshot(i, 1_000 + i as i64, vec![c]));
    }
    let full = plan(&data, vec![t], snaps);
    let mut partial = full.clone();
    partial.snapshots.truncate(1);
    let mut conn = CatalogConnection::open(config).await.unwrap();
    let r1 = apply(&partial, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    assert_eq!(r1.committed.len(), 1);
    let r2 = apply(&full, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    assert_eq!(r2.skipped, vec![0]);
    assert_eq!(r2.committed.iter().map(|c| c.ordinal).collect::<Vec<_>>(), vec![1, 2]);
    let r3 = apply(&full, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    assert_eq!(r3.skipped, vec![0, 1, 2]);
    assert!(r3.committed.is_empty());
    assert_eq!(
        scalar(&mut conn, "SELECT count(*) FROM {T:ducklake_data_file}").await,
        "3"
    );
    assert_eq!(
        scalar(&mut conn, "SELECT max(row_id_start) FROM {T:ducklake_data_file}").await,
        "2"
    );
}

async fn bulk_insert_path(backend: Backend) {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let root = src.join("t");
    let t = table_plan(
        0,
        "main",
        "t",
        &root,
        vec![col(1, "id", DataType::Int64), col(2, "name", DataType::String)],
    );
    let mut c = change(0, true);
    for i in 0..5i64 {
        let f = root.join(format!("f{i}.parquet"));
        let ft = simple_file(&f, &[i * 2, i * 2 + 1], true);
        let mut stats = BTreeMap::new();
        stats.insert(1, int_stats(2, 0, i * 2, i * 2 + 1));
        stats.insert(2, str_stats(2, "even", "odd"));
        c.files_added.push(planned_file(&f, ft, stats));
    }
    let p = plan(&data, vec![t], vec![snapshot(0, 1_000, vec![c])]);
    let mut conn = CatalogConnection::open(config).await.unwrap();
    let o = dlm_ducklake::ApplyOptions {
        bulk_threshold: 1,
        ..opts()
    };
    apply(&p, &mut conn, &StubDeleteWriter, &o).await.unwrap();
    let df = rows(
        &mut conn,
        "SELECT path, row_id_start, CASE WHEN path_is_relative THEN 1 ELSE 0 END FROM {T:ducklake_data_file} \
         ORDER BY data_file_id",
    )
    .await;
    assert_eq!(df.len(), 5);
    for (i, r) in df.iter().enumerate() {
        assert_eq!(r, &[format!("f{i}.parquet"), (i * 2).to_string(), "1".to_string()]);
    }
    let fs = rows(
        &mut conn,
        "SELECT min_value, max_value, CASE WHEN min_is_exact THEN 1 ELSE 0 END FROM {T:ducklake_file_column_stats} \
         WHERE column_id = 1 ORDER BY data_file_id",
    )
    .await;
    assert_eq!(fs[4], ["8", "9", "1"]);
    let tcs = rows(
        &mut conn,
        "SELECT min_value, max_value FROM {T:ducklake_table_column_stats} WHERE column_id = 1",
    )
    .await;
    assert_eq!(tcs, vec![vec!["0", "9"]]);
}

async fn refuses_unknown_spec(backend: Backend) {
    let (dir, data, _src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let mut conn = CatalogConnection::open(config.clone()).await.unwrap();
    conn.backend_mut()
        .execute(
            "UPDATE {T:ducklake_metadata} SET value = '2.0-dev1' WHERE key = 'version' AND scope IS NULL",
            &[],
        )
        .await
        .unwrap();
    let err = CatalogConnection::open(config).await.unwrap_err().to_string();
    assert!(err.contains("2.0-dev1"), "{err}");
}
