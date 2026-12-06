//! Column changes between snapshots (history plans: `TableChange::columns`)
//! read back through the real DuckLake extension, with time travel to every
//! snapshot. Runs only when `DLM_DUCKDB_BIN` is set; the Postgres variant
//! also needs `DLM_TEST_PG`.

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use common::*;
use dlm_ducklake::bootstrap::{attach_sql, run_duckdb_sql};
use dlm_ducklake::{
    CatalogConfig, CatalogConnection, apply, bootstrap_with_duckdb, duckdb_bin_from_env, prepare_catalog,
};
use dlm_model::plan::{MigrationPlan, PlannedColumn};
use dlm_model::schema::{DataType, Field};
use dlm_model::spec::SpecVersion;

fn duckdb() -> Option<PathBuf> {
    let bin = duckdb_bin_from_env();
    if bin.is_none() {
        eprintln!("note: DLM_DUCKDB_BIN is unset or missing; skipping");
    }
    bin
}

fn s_col(children: Vec<PlannedColumn>) -> PlannedColumn {
    let fields = children
        .iter()
        .map(|c| Field::new(c.column_id, c.name.clone(), c.ty.clone(), true))
        .collect();
    nested(4, "s", DataType::Struct { fields }, children)
}

/// 1: create (id, name); 2: add x INT, s STRUCT(a); 3: rename name ->
/// label; 4: widen x to BIGINT and add a file; 5: drop label, add s.b.
fn column_plan(data: &Path, src: &Path, spec: SpecVersion) -> MigrationPlan {
    let root = src.join("t");
    let f1 = root.join("data/f1.parquet");
    let ft1 = simple_file(&f1, &[1, 2], true);
    let f2 = root.join("data/f2.parquet");
    let ft2 = write_parquet(
        &f2,
        "message schema { required int64 id = 1; optional binary name (STRING) = 2; optional int32 x = 3; }",
        1,
        vec![
            flat(Leaf::I64(vec![3])),
            leveled(Leaf::Str(vec!["three".into()]), vec![1], None),
            leveled(Leaf::I32(vec![30]), vec![1], None),
        ],
    );
    let f3 = root.join("data/f3.parquet");
    let ft3 = write_parquet(
        &f3,
        "message schema { required int64 id = 1; optional binary label (STRING) = 2; optional int64 x = 3; }",
        1,
        vec![
            flat(Leaf::I64(vec![4])),
            leveled(Leaf::Str(vec!["four".into()]), vec![1], None),
            leveled(Leaf::I64(vec![4_000_000_000]), vec![1], None),
        ],
    );
    let id = col(1, "id", DataType::Int64);
    let a = col(5, "a", DataType::Int32);
    let b = col(6, "b", DataType::String);
    let v1 = vec![id.clone(), col(2, "name", DataType::String)];
    let v2 = vec![
        id.clone(),
        col(2, "name", DataType::String),
        col(3, "x", DataType::Int32),
        s_col(vec![a.clone()]),
    ];
    let v3 = vec![
        id.clone(),
        col(2, "label", DataType::String),
        col(3, "x", DataType::Int32),
        s_col(vec![a.clone()]),
    ];
    let v4 = vec![
        id.clone(),
        col(2, "label", DataType::String),
        col(3, "x", DataType::Int64),
        s_col(vec![a.clone()]),
    ];
    let v5 = vec![id, col(3, "x", DataType::Int64), s_col(vec![a, b])];

    let mut t = table_plan(0, "main", "t", &root, v5.clone());
    t.reserved_columns = vec![col(2, "label", DataType::String)];
    let mut c1 = change(0, true);
    c1.columns = Some(v1);
    c1.files_added.push(planned_file(&f1, ft1, BTreeMap::new()));
    let mut c2 = change(0, false);
    c2.columns = Some(v2);
    let mut st = BTreeMap::new();
    st.insert(3, int_stats(1, 0, 30, 30));
    c2.files_added.push(planned_file(&f2, ft2, st));
    let mut c3 = change(0, false);
    c3.columns = Some(v3);
    let mut c4 = change(0, false);
    c4.columns = Some(v4);
    let mut st = BTreeMap::new();
    st.insert(3, int_stats(1, 0, 4_000_000_000, 4_000_000_000));
    c4.files_added.push(planned_file(&f3, ft3, st));
    let mut c5 = change(0, false);
    c5.columns = Some(v5);
    let mut p = plan(
        data,
        vec![t],
        vec![
            snapshot(0, 1_600_000_000_000, vec![c1]),
            snapshot(1, 1_600_000_001_000, vec![c2]),
            snapshot(2, 1_600_000_002_000, vec![c3]),
            snapshot(3, 1_600_000_003_000, vec![c4]),
            snapshot(4, 1_600_000_004_000, vec![c5]),
        ],
    );
    p.spec = spec;
    p
}

async fn check(bin: &Path, config: &CatalogConfig) {
    let attach = attach_sql(config, "lake", None, None);
    let q = |sql: String| format!(".mode csv\n.headers off\n{attach}\n{sql}\n");
    let run = |sql: String| async move { run_duckdb_sql(bin, &sql, None).await.expect("duckdb query") };
    let lines = |s: String| s.lines().map(str::to_string).collect::<Vec<_>>();
    let describe = |v: u32| {
        format!(
            "SELECT string_agg(column_name || ' ' || column_type, ', ') FROM \
             (DESCRIBE SELECT * FROM lake.main.t AT (VERSION => {v}));"
        )
    };
    let schemas: Vec<String> = {
        let sql = (1..=5).map(describe).collect::<Vec<_>>().join("\n");
        lines(run(q(sql)).await)
    };
    assert_eq!(
        schemas,
        [
            "\"id BIGINT, name VARCHAR\"",
            "\"id BIGINT, name VARCHAR, x INTEGER, s STRUCT(a INTEGER)\"",
            "\"id BIGINT, label VARCHAR, x INTEGER, s STRUCT(a INTEGER)\"",
            "\"id BIGINT, label VARCHAR, x BIGINT, s STRUCT(a INTEGER)\"",
            "\"id BIGINT, x BIGINT, s STRUCT(a INTEGER, b VARCHAR)\"",
        ]
    );
    let rows = |v: u32, cols: &str| {
        format!("SELECT string_agg(concat_ws(':', {cols}), ' ' ORDER BY id) FROM lake.main.t AT (VERSION => {v});")
    };
    let data = lines(
        run(q([
            rows(1, "id, name"),
            rows(2, "id, name, x"),
            rows(3, "id, label, x"),
            rows(4, "id, label, x"),
            rows(5, "id, x"),
        ]
        .join("\n")))
        .await,
    );
    assert_eq!(
        data,
        [
            "1:odd 2:even",
            "1:odd 2:even 3:three:30",
            "1:odd 2:even 3:three:30",
            "1:odd 2:even 3:three:30 4:four:4000000000",
            "1 2 3:30 4:4000000000",
        ]
    );
    // Native DDL and DML after the migration: new column ids must not reuse
    // any migrated id (dropped 2 included).
    let after = lines(
        run(q("ALTER TABLE lake.main.t ADD COLUMN y INTEGER;\n\
               INSERT INTO lake.main.t VALUES (5, 5, {'a': 1, 'b': 'z'}, 7);\n\
               SELECT count(*), sum(y), max(x) FROM lake.main.t;"
            .into()))
        .await,
    );
    assert_eq!(after, ["5,7,4000000000"]);
}

async fn migrate(config: &CatalogConfig, data: &Path, src: &Path, spec: SpecVersion) {
    let mut conn = CatalogConnection::open(config.clone()).await.unwrap();
    prepare_catalog(&mut conn).await.unwrap();
    let p = column_plan(data, src, spec);
    let report = apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    assert_eq!(report.committed.len(), 5);
    let changes = rows(
        &mut conn,
        "SELECT snapshot_id, changes_made FROM {T:ducklake_snapshot_changes} WHERE snapshot_id > 0 ORDER BY snapshot_id",
    )
    .await;
    let changes: Vec<String> = changes.into_iter().map(|r| r[1].clone()).collect();
    assert!(changes[0].starts_with("created_table:"), "{changes:?}");
    assert_eq!(changes[1], "inserted_into_table:1,altered_table:1");
    assert_eq!(changes[2], "altered_table:1");
    assert_eq!(changes[4], "altered_table:1");
    let versions = rows(
        &mut conn,
        "SELECT begin_snapshot, schema_version FROM {T:ducklake_schema_versions} WHERE table_id = 1 ORDER BY begin_snapshot",
    )
    .await;
    assert_eq!(versions.len(), 5, "{versions:?}");
    // Column rows: name ended at 3 (renamed), label ended at 5 (dropped),
    // x INTEGER ended at 4 (widened).
    let cols = rows(
        &mut conn,
        "SELECT column_id, column_name, column_type, begin_snapshot, COALESCE(CAST(end_snapshot AS VARCHAR), '-') \
         FROM {T:ducklake_column} WHERE table_id = 1 ORDER BY column_id, begin_snapshot",
    )
    .await;
    let cols: Vec<String> = cols.into_iter().map(|r| r.join(" ")).collect();
    assert_eq!(
        cols,
        [
            "1 id int64 1 -",
            "2 name varchar 1 3",
            "2 label varchar 3 5",
            "3 x int32 2 4",
            "3 x int64 4 -",
            "4 s struct 2 -",
            "5 a int32 2 -",
            "6 b varchar 5 -",
        ]
    );
}

async fn case(bin: &Path, config: CatalogConfig, data: &Path, src: &Path, spec: SpecVersion) {
    bootstrap_with_duckdb(bin, &config, data.to_str().unwrap(), spec)
        .await
        .unwrap();
    migrate(&config, data, src, spec).await;
    check(bin, &config).await;
}

#[tokio::test]
async fn column_changes_time_travel_sqlite() {
    let Some(bin) = duckdb() else { return };
    for spec in [SpecVersion::V1_1, SpecVersion::V1_0] {
        let (dir, data, src) = tmp();
        let config = CatalogConfig::parse(&format!("sqlite:{}", dir.path().join("c.sqlite").display()), None).unwrap();
        case(&bin, config, &data, &src, spec).await;
    }
}

#[tokio::test]
async fn column_changes_time_travel_postgres() {
    let Some(bin) = duckdb() else { return };
    let Ok(dsn) = std::env::var("DLM_TEST_PG") else {
        eprintln!("note: DLM_TEST_PG is unset; skipping");
        return;
    };
    for spec in [SpecVersion::V1_1, SpecVersion::V1_0] {
        let (_dir, data, src) = tmp();
        let schema = format!("hc_{}", uuid::Uuid::new_v4().simple());
        let config = CatalogConfig::parse(&format!("postgres:{dsn}"), Some(&schema)).unwrap();
        case(&bin, config, &data, &src, spec).await;
    }
}
