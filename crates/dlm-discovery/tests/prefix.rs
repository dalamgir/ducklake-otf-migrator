//! Prefix scan on local layouts and on the Spark fixtures in $DLM_FIXTURES.

use dlm_discovery::prefix::PrefixScan;
use dlm_discovery::{Catalog, DiscoverOptions, Route, discover_all};
use dlm_model::ids::ObjectUrl;
use dlm_model::table::SourceFormat;
use dlm_storage::Storage;
use std::path::Path;
use std::sync::Arc;

fn touch(root: &Path, rel: &str, bytes: &[u8]) {
    let p = root.join(rel);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, bytes).unwrap();
}

#[tokio::test]
async fn classifies_tables_and_one_level_of_databases() {
    let d = tempfile::tempdir().unwrap();
    let r = d.path();
    touch(r, "delta_t/_delta_log/00000000000000000000.json", b"{}");
    touch(r, "delta_t/part-0.parquet", b"x");
    touch(r, "hudi_t/.hoodie/hoodie.properties", b"x");
    touch(r, "ice_t/metadata/v1.metadata.json", b"{}");
    touch(r, "ice_t/metadata/v2.metadata.json", b"{}");
    touch(r, "ice_t/data/x.parquet", b"x");
    touch(r, "hive_t/region=eu/dt=1/part-0.parquet", b"x");
    touch(r, "hive_t/_SUCCESS", b"");
    touch(r, "db1/flat/000000_0", b"x");
    touch(r, "db1/orc_t/k=1/f.orc", b"x");
    touch(r, "db1/notes/readme.md", b"x");
    touch(r, "_tmp/x.parquet", b"x");
    let scan = PrefixScan::new(
        Arc::new(Storage::local()),
        ObjectUrl::parse(r.to_str().unwrap()).unwrap(),
    );
    let report = discover_all(&scan, &DiscoverOptions::default()).await.unwrap();
    let got: Vec<(String, SourceFormat, bool)> = report
        .tables
        .iter()
        .map(|t| (t.locator.ident.to_string(), t.locator.format, t.route == Route::Read))
        .collect();
    let mut got = got;
    got.sort();
    assert_eq!(
        got,
        vec![
            ("db1.flat".to_string(), SourceFormat::Hive, true),
            ("db1.orc_t".to_string(), SourceFormat::Hive, false),
            ("delta_t".to_string(), SourceFormat::Delta, true),
            ("hive_t".to_string(), SourceFormat::Hive, true),
            ("hudi_t".to_string(), SourceFormat::Hudi, true),
            ("ice_t".to_string(), SourceFormat::Iceberg, true),
        ]
    );
    let ice = report.tables.iter().find(|t| t.locator.ident.name == "ice_t").unwrap();
    assert!(
        ice.locator
            .metadata_location
            .as_ref()
            .unwrap()
            .as_str()
            .ends_with("ice_t/metadata/v2.metadata.json")
    );
    assert_eq!(
        scan.list_namespaces().await.unwrap(),
        vec![Vec::<String>::new(), vec!["db1".to_string()]]
    );
}

#[tokio::test]
async fn spark_fixtures() {
    let root = std::env::var("DLM_FIXTURES").unwrap_or_else(|_| "/tmp/dlm-fixtures".into());
    if !Path::new(&root).join("fixtures.json").exists() {
        eprintln!("no Spark fixtures at {root}; skipping");
        return;
    }
    let scan = PrefixScan::new(Arc::new(Storage::local()), ObjectUrl::parse(&root).unwrap());
    let tables = scan.scan().await.unwrap();
    let manifest: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(Path::new(&root).join("fixtures.json")).unwrap()).unwrap();
    for t in manifest["tables"].as_array().unwrap() {
        let rel = t["relative_path"].as_str().unwrap();
        let (ns, name) = rel.rsplit_once('/').unwrap();
        let found = tables
            .iter()
            .find(|d| d.locator.ident.name == name && d.locator.ident.namespace == vec![ns.to_string()])
            .unwrap_or_else(|| panic!("{rel} not discovered"));
        let want = match t["format"].as_str().unwrap() {
            "iceberg" => SourceFormat::Iceberg,
            "delta" => SourceFormat::Delta,
            "hudi" => SourceFormat::Hudi,
            _ => SourceFormat::Hive,
        };
        assert_eq!(found.locator.format, want, "{rel}");
        assert_eq!(found.route, Route::Read, "{rel}");
        if want == SourceFormat::Iceberg {
            assert!(found.locator.metadata_location.is_some(), "{rel}");
        }
    }
}
