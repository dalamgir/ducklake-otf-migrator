//! Conformance through the real DuckLake extension: catalogs written by
//! `apply` are attached by a DuckDB CLI and read back, including time
//! travel and a native INSERT afterwards (which proves the id counters and
//! `next_row_id` are consistent). Runs only when `DLM_DUCKDB_BIN` names a
//! DuckDB CLI with the ducklake and sqlite extensions; skipped otherwise.

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use common::*;
use dlm_ducklake::bootstrap::{attach_sql, run_duckdb_sql};
use dlm_ducklake::{
    CatalogConfig, CatalogConnection, apply, bootstrap_with_ddl, bootstrap_with_duckdb, duckdb_bin_from_env,
    prepare_catalog,
};
use dlm_model::plan::{MigrationPlan, PlannedPartitionField, PlannedPartitionSpec};
use dlm_model::schema::{DataType, FieldId};
use dlm_model::spec::SpecVersion;
use dlm_model::table::{ColumnBinding, NameMap, NameMapEntry, SpecId, Transform};
use dlm_model::value::Value;

fn duckdb() -> Option<PathBuf> {
    let bin = duckdb_bin_from_env();
    if bin.is_none() {
        eprintln!("note: DLM_DUCKDB_BIN is unset or missing; skipping the DuckDB conformance test");
    }
    bin
}

/// Four tables: nested, partitioned, name-mapped, and one with deletes,
/// an ended file and a file added after the deletes.
fn conformance_plan(data: &Path, src: &Path) -> MigrationPlan {
    // 0: nested struct/list/map.
    let nroot = src.join("nested");
    let nf = nroot.join("data/f1.parquet");
    let nfooter = write_nested_file(&nf);
    let nested_t = table_plan(0, "sales", "nested", &nroot, nested_columns());
    let mut c_nested = change(0, true);
    let mut nstats = BTreeMap::new();
    nstats.insert(1, int_stats(2, 0, 1, 2));
    c_nested.files_added.push(planned_file(&nf, nfooter, nstats));

    // 1: partitioned by identity(region), day(d).
    let proot = src.join("events");
    let pschema =
        "message schema { required int64 id = 1; required binary region (STRING) = 2; required int32 d (DATE) = 3; }";
    let mut events = table_plan(
        1,
        "main",
        "events",
        &proot,
        vec![
            col(1, "id", DataType::Int64),
            col(2, "region", DataType::String),
            col(3, "d", DataType::Date),
        ],
    );
    events.partition_specs.push(PlannedPartitionSpec {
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
    let mut c_events = change(1, true);
    for (i, (region, day)) in [("us", 19_723i32), ("eu", 19_724)].iter().enumerate() {
        let path = proot.join(format!("data/region={region}/f{i}.parquet"));
        let footer = write_parquet(
            &path,
            pschema,
            2,
            vec![
                flat(Leaf::I64(vec![i as i64 * 2, i as i64 * 2 + 1])),
                flat(Leaf::Str(vec![region.to_string(); 2])),
                flat(Leaf::I32(vec![*day; 2])),
            ],
        );
        let mut stats = BTreeMap::new();
        stats.insert(2, str_stats(2, region, region));
        let mut pf = planned_file(&path, footer, stats);
        pf.partition_spec = Some(0);
        pf.file.partition = vec![Value::String(region.to_string()), Value::Int(*day as i64)];
        c_events.files_added.push(pf);
    }

    // 2: files without field ids, bound by name.
    let hroot = src.join("hive_t");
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
    let mut hive = table_plan(
        2,
        "main",
        "hive_t",
        &hroot,
        vec![col(1, "id", DataType::Int64), col(2, "name", DataType::String)],
    );
    hive.name_maps.push(map.clone());
    let mut c_hive = change(2, true);
    for i in 0..2i64 {
        let path = hroot.join(format!("part-{i}.parquet"));
        let mut footer = simple_file(&path, &[i * 10, i * 10 + 1], false);
        footer.has_field_ids = false;
        let mut pf = planned_file(&path, footer, BTreeMap::new());
        pf.name_map = Some(0);
        pf.file.binding = ColumnBinding::ByName(map.clone());
        c_hive.files_added.push(pf);
    }

    // 3: deletes. f1 has ids 0..5; deletes {1,3} then {1,3,4}; f2 adds
    // 5..8; f1 is ended at the last snapshot.
    let troot = src.join("t");
    let f1 = troot.join("f1.parquet");
    let f2 = troot.join("f2.parquet");
    let ft1 = simple_file(&f1, &[0, 1, 2, 3, 4], true);
    let ft2 = simple_file(&f2, &[5, 6, 7], true);
    let t = table_plan(
        3,
        "main",
        "t",
        &troot,
        vec![col(1, "id", DataType::Int64), col(2, "name", DataType::String)],
    );
    let mut c0 = change(3, true);
    c0.files_added.push(planned_file(&f1, ft1, BTreeMap::new()));
    let mut c1 = change(3, false);
    c1.deletes.push(delete(&f1, &[1, 3], 5));
    let mut c2 = change(3, false);
    c2.deletes.push(delete(&f1, &[1, 3, 4], 5));
    let mut c3 = change(3, false);
    c3.files_added.push(planned_file(&f2, ft2, BTreeMap::new()));
    let mut c4 = change(3, false);
    c4.files_ended.push(url(&f1));

    plan(
        data,
        vec![nested_t, events, hive, t],
        vec![
            // Snapshot ids: 1 = tables 0-2; 2..6 = table t.
            snapshot(0, 1_600_000_000_000, vec![c_nested, c_events, c_hive]),
            snapshot(1, 1_600_000_001_000, vec![c0]),
            snapshot(2, 1_600_000_002_000, vec![c1]),
            snapshot(3, 1_600_000_002_000, vec![c2]),
            snapshot(4, 1_600_000_003_000, vec![c3]),
            snapshot(5, 1_600_000_004_000, vec![c4]),
        ],
    )
}

async fn check_with_duckdb(bin: &Path, config: &CatalogConfig) {
    let attach = attach_sql(config, "lake", None, None);
    let q = |sql: &str| format!(".mode csv\n.headers off\n{attach}\n{sql}\n");
    let run = |sql: String| async move { run_duckdb_sql(bin, &sql, None).await.expect("duckdb query") };
    let lines = |s: String| s.lines().map(str::to_string).collect::<Vec<_>>();

    let nested = run(q(
        "SELECT id, s.a, s.b, list_sum(l), cardinality(m), map_keys(m)[1] FROM lake.sales.nested ORDER BY id;",
    ))
    .await;
    assert_eq!(lines(nested), ["1,10,x,3,1,k", "2,20,y,3,1,j"]);

    let events = run(q(
        "SELECT region, count(*), min(d) FROM lake.main.events GROUP BY region ORDER BY region;\n\
         SELECT count(*) FROM lake.main.events WHERE region = 'us';",
    ))
    .await;
    assert_eq!(lines(events), ["eu,2,2024-01-02", "us,2,2024-01-01", "2"]);

    let hive = run(q("SELECT sum(id), count(*), count(name) FROM lake.main.hive_t;")).await;
    assert_eq!(lines(hive), ["22,4,4"]);

    // Time travel over the delete history; rowids continue after deletes.
    let t = run(q("SELECT count(*) FROM lake.main.t AT (VERSION => 2);\n\
         SELECT count(*) FROM lake.main.t AT (VERSION => 3);\n\
         SELECT string_agg(id::VARCHAR, ' ' ORDER BY id) FROM lake.main.t AT (VERSION => 4);\n\
         SELECT count(*), min(rowid), max(rowid) FROM lake.main.t AT (VERSION => 5);\n\
         SELECT count(*), min(rowid), max(rowid) FROM lake.main.t;\n\
         SELECT count(*) FROM lake.main.t AT (TIMESTAMP => TIMESTAMPTZ '2020-09-13 12:26:41+00');"))
    .await;
    assert_eq!(lines(t), ["5", "3", "0 2", "5,0,7", "3,5,7", "5"]);

    // A native write after the migration must not collide with migrated ids.
    let after = run(q("INSERT INTO lake.main.t VALUES (100, 'native');\n\
         SELECT count(*), max(rowid) FROM lake.main.t;\n\
         CREATE TABLE lake.main.native_t (x INTEGER);\n\
         INSERT INTO lake.main.native_t VALUES (1);\n\
         SELECT count(*) FROM lake.main.native_t;"))
    .await;
    assert_eq!(lines(after), ["4,8", "1"]);
}

async fn migrate(config: &CatalogConfig, data: &Path, src: &Path) {
    let mut conn = CatalogConnection::open(config.clone()).await.unwrap();
    prepare_catalog(&mut conn).await.unwrap();
    let p = conformance_plan(data, src);
    let report = apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
    assert_eq!(report.committed.len(), 6);
}

#[tokio::test]
async fn extension_reads_ddl_bootstrapped_sqlite_catalog() {
    let Some(bin) = duckdb() else { return };
    let (dir, data, src) = tmp();
    let config = CatalogConfig::parse(&format!("sqlite:{}", dir.path().join("c.sqlite").display()), None).unwrap();
    bootstrap_with_ddl(&config, data.to_str().unwrap(), SpecVersion::V1_1)
        .await
        .unwrap();
    migrate(&config, &data, &src).await;
    check_with_duckdb(&bin, &config).await;
}

#[tokio::test]
async fn extension_reads_extension_bootstrapped_sqlite_catalog() {
    let Some(bin) = duckdb() else { return };
    let (dir, data, src) = tmp();
    let config = CatalogConfig::parse(&format!("sqlite:{}", dir.path().join("c.sqlite").display()), None).unwrap();
    bootstrap_with_duckdb(&bin, &config, data.to_str().unwrap(), SpecVersion::V1_1)
        .await
        .unwrap();
    migrate(&config, &data, &src).await;
    check_with_duckdb(&bin, &config).await;
}

#[tokio::test]
async fn extension_reads_postgres_catalog() {
    let Some(bin) = duckdb() else { return };
    let Ok(dsn) = std::env::var("DLM_TEST_PG") else {
        eprintln!("note: DLM_TEST_PG is unset; skipping");
        return;
    };
    let (_dir, data, src) = tmp();
    let schema = format!("c_{}", uuid::Uuid::new_v4().simple());
    let config = CatalogConfig::parse(&format!("postgres:{dsn}"), Some(&schema)).unwrap();
    bootstrap_with_duckdb(&bin, &config, data.to_str().unwrap(), SpecVersion::V1_1)
        .await
        .unwrap();
    migrate(&config, &data, &src).await;
    check_with_duckdb(&bin, &config).await;
}

/// Column names and types of every catalog table.
async fn catalog_shape(config: &CatalogConfig) -> Vec<(String, Vec<(String, String)>)> {
    let mut conn = CatalogConnection::open(config.clone()).await.unwrap();
    let mut out = Vec::new();
    // Every table the extension creates at spec 1.1 (sqlite_master after
    // ATTACH with the 1f386d5 toolchain).
    const TABLES: [&str; 29] = [
        "ducklake_column",
        "ducklake_column_mapping",
        "ducklake_column_tag",
        "ducklake_data_file",
        "ducklake_delete_file",
        "ducklake_file_column_stats",
        "ducklake_file_partition_value",
        "ducklake_file_variant_stats",
        "ducklake_files_scheduled_for_deletion",
        "ducklake_inlined_data_tables",
        "ducklake_macro",
        "ducklake_macro_impl",
        "ducklake_macro_parameters",
        "ducklake_metadata",
        "ducklake_name_mapping",
        "ducklake_partition_column",
        "ducklake_partition_info",
        "ducklake_schema",
        "ducklake_schema_versions",
        "ducklake_snapshot",
        "ducklake_snapshot_changes",
        "ducklake_sort_expression",
        "ducklake_sort_info",
        "ducklake_table",
        "ducklake_table_column_stats",
        "ducklake_table_stats",
        "ducklake_tag",
        "ducklake_view",
        "ducklake_view_column_tag",
    ];
    for t in TABLES {
        let cols = conn.backend_mut().table_columns(t).await.unwrap();
        assert!(!cols.is_empty(), "{t} missing in {}", config.url.redacted());
        out.push((
            t.to_string(),
            cols.into_iter()
                .map(|c| (c.name, c.data_type.to_ascii_lowercase()))
                .collect(),
        ));
    }
    out
}

/// The DDL bootstrap creates the same tables, columns and column types as
/// the extension's own ATTACH.
#[tokio::test]
async fn ddl_bootstrap_matches_extension() {
    let Some(bin) = duckdb() else { return };
    let (dir, data, _src) = tmp();
    let mut configs = vec![(
        CatalogConfig::parse(&format!("sqlite:{}", dir.path().join("a.sqlite").display()), None).unwrap(),
        CatalogConfig::parse(&format!("sqlite:{}", dir.path().join("b.sqlite").display()), None).unwrap(),
    )];
    if let Ok(dsn) = std::env::var("DLM_TEST_PG") {
        let a = format!("ca_{}", uuid::Uuid::new_v4().simple());
        let b = format!("cb_{}", uuid::Uuid::new_v4().simple());
        configs.push((
            CatalogConfig::parse(&format!("postgres:{dsn}"), Some(&a)).unwrap(),
            CatalogConfig::parse(&format!("postgres:{dsn}"), Some(&b)).unwrap(),
        ));
    }
    for (ext, ddl) in configs {
        bootstrap_with_duckdb(&bin, &ext, data.to_str().unwrap(), SpecVersion::V1_1)
            .await
            .unwrap();
        bootstrap_with_ddl(&ddl, data.to_str().unwrap(), SpecVersion::V1_1)
            .await
            .unwrap();
        assert_eq!(catalog_shape(&ddl).await, catalog_shape(&ext).await);
    }
}

/// A one-table, one-file plan with `catalog_options`.
fn options_plan(data: &Path, src: &Path, catalog: &[(&str, &str)], table: &[(&str, &str)]) -> MigrationPlan {
    let root = src.join("opt_t");
    let f = root.join("f0.parquet");
    let footer = simple_file(&f, &[1, 2], true);
    let mut t = table_plan(
        0,
        "main",
        "opt_t",
        &root,
        vec![col(1, "id", DataType::Int64), col(2, "name", DataType::String)],
    );
    t.options = table.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    let mut c = change(0, true);
    c.files_added.push(planned_file(&f, footer, BTreeMap::new()));
    let mut p = plan(data, vec![t], vec![snapshot(0, 1_600_000_000_000, vec![c])]);
    p.catalog_options = catalog.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    p
}

/// `ducklake_options('lake')` rows for the rollback windows, as
/// `name,value,scope,scope_entry`.
async fn window_options(bin: &Path, config: &CatalogConfig) -> Vec<String> {
    let sql = format!(
        ".mode csv\n.headers off\n{}\nSELECT option_name, value, scope, coalesce(scope_entry, '') FROM ducklake_options('lake') \
         WHERE option_name IN ('expire_older_than', 'delete_older_than') ORDER BY ALL;\n",
        attach_sql(config, "lake", None, None)
    );
    run_duckdb_sql(bin, &sql, None)
        .await
        .unwrap()
        .lines()
        .map(str::to_string)
        .collect()
}

/// The plan's `catalog_options` become global options the extension reads
/// back with `ducklake_options`, never shortening a longer existing window;
/// a global-only key among table options is lifted to the catalog too.
#[tokio::test]
async fn catalog_options_are_global_minimums() {
    let Some(bin) = duckdb() else { return };
    let mut backends = vec![None];
    if std::env::var("DLM_TEST_PG").is_ok() {
        backends.push(Some(()));
    } else {
        eprintln!("note: DLM_TEST_PG is unset; the Postgres variant is skipped");
    }
    for pg in backends {
        // (preset expire_older_than, expected after apply)
        for (preset, expected) in [
            (None, "14 days"),
            (Some("1 month"), "1 month"),
            (Some("2 days"), "14 days"),
            (Some("336:00:00"), "336:00:00"),
        ] {
            let (dir, data, src) = tmp();
            let config = match pg {
                None => CatalogConfig::parse(&format!("sqlite:{}", dir.path().join("c.sqlite").display()), None),
                Some(()) => CatalogConfig::parse(
                    &format!("postgres:{}", std::env::var("DLM_TEST_PG").unwrap()),
                    Some(&format!("o_{}", uuid::Uuid::new_v4().simple())),
                ),
            }
            .unwrap();
            bootstrap_with_duckdb(&bin, &config, data.to_str().unwrap(), SpecVersion::V1_1)
                .await
                .unwrap();
            if let Some(v) = preset {
                let sql = format!(
                    "{}\nCALL ducklake_set_option('lake', 'expire_older_than', '{v}');\n",
                    attach_sql(&config, "lake", None, None)
                );
                run_duckdb_sql(&bin, &sql, None).await.unwrap();
            }
            let p = options_plan(
                &data,
                &src,
                &[("expire_older_than", "14 days")],
                &[("delete_older_than", "3 days"), ("auto_compact", "false")],
            );
            let mut conn = CatalogConnection::open(config.clone()).await.unwrap();
            prepare_catalog(&mut conn).await.unwrap();
            let report = apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
            assert!(report.warnings.is_empty(), "{:?}", report.warnings);
            assert_eq!(report.catalog_options.len(), 2, "{:?}", report.catalog_options);
            assert_eq!(
                window_options(&bin, &config).await,
                [
                    "delete_older_than,3 days,GLOBAL,".to_string(),
                    format!("expire_older_than,{expected},GLOBAL,"),
                ],
                "preset {preset:?}"
            );
            // Re-applying is a no-op for the options.
            apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap();
            assert_eq!(window_options(&bin, &config).await.len(), 2);
            // The table option still lands per table.
            let sql = format!(
                ".mode csv\n.headers off\n{}\nSELECT option_name, value, scope, scope_entry FROM ducklake_options('lake') WHERE scope = 'TABLE';\n",
                attach_sql(&config, "lake", None, None)
            );
            let out = run_duckdb_sql(&bin, &sql, None).await.unwrap();
            assert_eq!(out.trim(), "auto_compact,false,TABLE,main.opt_t");
        }
    }
}
