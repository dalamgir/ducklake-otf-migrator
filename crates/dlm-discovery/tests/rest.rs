//! Iceberg REST and Unity Catalog against recorded JSON responses.

use dlm_discovery::iceberg_rest::{IcebergRestCatalog, RestAuth};
use dlm_discovery::unity::UnityCatalog;
use dlm_discovery::{Catalog, DiscoverOptions, HiveColumn, Route, discover_all, props};
use dlm_model::table::SourceFormat;
use std::path::Path;
use wiremock::matchers::{header, method, path, query_param, query_param_is_missing};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn json(dir: &str, name: &str) -> ResponseTemplate {
    let body = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(dir)
            .join(name),
    )
    .unwrap();
    ResponseTemplate::new(200)
        .insert_header("content-type", "application/json")
        .set_body_string(body)
}

async fn get(s: &MockServer, p: &str, resp: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path(p))
        .respond_with(resp)
        .with_priority(5)
        .mount(s)
        .await;
}

#[tokio::test]
async fn iceberg_rest_lists_nested_namespaces_pages_and_loads_tables() {
    let s = MockServer::start().await;
    let r = |n: &str| json("iceberg_rest", n);
    Mock::given(method("POST"))
        .and(path("/v1/oauth/tokens"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"access_token":"tok","token_type":"bearer"}"#))
        .expect(1)
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .and(query_param("warehouse", "s3://wh"))
        .and(header("authorization", "Bearer tok"))
        .respond_with(r("config.json"))
        .mount(&s)
        .await;
    let ns = "/v1/wh1/namespaces";
    Mock::given(method("GET"))
        .and(path(ns))
        .and(query_param_is_missing("parent"))
        .and(query_param("pageToken", "ns2"))
        .respond_with(r("namespaces_2.json"))
        .with_priority(1)
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path(ns))
        .and(query_param("parent", "analytics"))
        .respond_with(r("namespaces_analytics.json"))
        .with_priority(1)
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path(ns))
        .and(query_param("parent", "analytics\u{1f}daily"))
        .respond_with(r("namespaces_empty.json"))
        .with_priority(1)
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path(ns))
        .and(query_param("parent", "raw"))
        .respond_with(r("namespaces_empty.json"))
        .with_priority(1)
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path(ns))
        .and(query_param_is_missing("parent"))
        .respond_with(r("namespaces_1.json"))
        .with_priority(3)
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/wh1/namespaces/analytics/tables"))
        .and(query_param("pageToken", "t2"))
        .respond_with(r("tables_analytics_2.json"))
        .with_priority(1)
        .mount(&s)
        .await;
    get(&s, "/v1/wh1/namespaces/analytics/tables", r("tables_analytics.json")).await;
    get(
        &s,
        "/v1/wh1/namespaces/analytics%1Fdaily/tables",
        r("tables_daily.json"),
    )
    .await;
    get(
        &s,
        "/v1/wh1/namespaces/raw/tables",
        ResponseTemplate::new(200).set_body_string(r#"{"identifiers":[]}"#),
    )
    .await;
    get(&s, "/v1/wh1/namespaces/analytics/tables/events", r("load_events.json")).await;
    get(&s, "/v1/wh1/namespaces/analytics/tables/users", r("load_users.json")).await;
    get(
        &s,
        "/v1/wh1/namespaces/analytics%1Fdaily/tables/rollup",
        r("load_rollup.json"),
    )
    .await;

    let cat = IcebergRestCatalog::new(s.uri())
        .with_warehouse("s3://wh")
        .with_auth(RestAuth::ClientCredentials {
            client_id: "id".into(),
            client_secret: "secret".into(),
            scope: None,
            server_uri: None,
        });
    let nss = cat.list_namespaces().await.unwrap();
    assert_eq!(
        nss,
        vec![
            vec!["analytics".to_string()],
            vec!["analytics".to_string(), "daily".to_string()],
            vec!["raw".to_string()]
        ]
    );
    let report = discover_all(&cat, &DiscoverOptions::default()).await.unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    let names: Vec<String> = report.tables.iter().map(|t| t.locator.ident.to_string()).collect();
    assert_eq!(names, ["analytics.events", "analytics.users", "analytics.daily.rollup"]);
    let ev = &report.tables[0];
    assert_eq!(ev.locator.format, SourceFormat::Iceberg);
    assert_eq!(ev.route, Route::Read);
    assert_eq!(ev.locator.location.as_str(), "s3://wh/analytics/events");
    assert_eq!(
        ev.locator.metadata_location.as_ref().unwrap().as_str(),
        "s3://wh/analytics/events/metadata/00002-7f.metadata.json"
    );
    assert_eq!(ev.locator.properties["owner"], "etl");
    assert!(
        !ev.locator.properties.values().any(|v| v == "VENDED"),
        "vended credentials must not reach the locator"
    );
    assert_eq!(report.tables[2].locator.location.as_str(), "gs://wh/daily/rollup");
}

#[tokio::test]
async fn unity_lists_tables_formats_and_grants() {
    let s = MockServer::start().await;
    let r = |n: &str| json("unity", n);
    let api = "/api/2.1/unity-catalog";
    get(&s, &format!("{api}/catalogs"), r("catalogs.json")).await;
    Mock::given(method("GET"))
        .and(path(format!("{api}/schemas")))
        .and(query_param("catalog_name", "main"))
        .respond_with(r("schemas.json"))
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("{api}/tables")))
        .and(query_param("page_token", "p2"))
        .respond_with(r("tables_2.json"))
        .with_priority(1)
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("{api}/tables")))
        .and(query_param("catalog_name", "main"))
        .and(query_param("schema_name", "default"))
        .and(header("authorization", "Bearer dapi"))
        .respond_with(r("tables_1.json"))
        .with_priority(3)
        .mount(&s)
        .await;
    get(
        &s,
        &format!("{api}/permissions/catalog/main"),
        r("permissions_catalog.json"),
    )
    .await;
    get(
        &s,
        &format!("{api}/permissions/schema/main.default"),
        r("permissions_schema.json"),
    )
    .await;
    Mock::given(method("GET"))
        .and(wiremock::matchers::path_regex(format!("^{api}/permissions/table/.*$")))
        .respond_with(r("permissions_table.json"))
        .mount(&s)
        .await;

    let uc = UnityCatalog::new(s.uri()).with_token("dapi");
    let report = discover_all(
        &uc,
        &DiscoverOptions {
            with_grants: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    let t = |n: &str| report.tables.iter().find(|t| t.locator.ident.name == n).unwrap();
    assert_eq!(report.tables.len(), 5);
    assert_eq!(t("marksheet").locator.format, SourceFormat::Delta);
    assert_eq!(t("marksheet").locator.ident.namespace, vec!["main", "default"]);

    let pq = t("user_countries");
    assert_eq!(pq.locator.format, SourceFormat::Hive);
    assert_eq!(pq.route, Route::Read);
    assert!(pq.locator.hive_partitions.is_none(), "Unity has no partition list");
    let cols: Vec<HiveColumn> = serde_json::from_str(&pq.locator.properties[props::COLUMNS]).unwrap();
    let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        ["first_name", "age", "ts"],
        "position order, partition column removed"
    );
    let keys: Vec<HiveColumn> = serde_json::from_str(&pq.locator.properties[props::PARTITION_KEYS]).unwrap();
    assert_eq!(keys, vec![HiveColumn::new("country", "string")]);

    let ice = t("ice");
    assert_eq!(ice.locator.format, SourceFormat::Iceberg);
    assert!(ice.locator.metadata_location.is_some());
    assert!(matches!(&t("csv_raw").route, Route::Rewrite(r) if r.contains("csv")));
    assert!(matches!(&t("v").route, Route::Skip(_)));

    let g = &report.grants;
    assert!(
        g.iter()
            .any(|x| x.object_type == "catalog" && x.privilege == "USE_CATALOG")
    );
    assert!(
        g.iter()
            .any(|x| x.object == "main.default" && x.privilege == "SELECT" && x.principal == "analysts")
    );
    assert!(
        g.iter()
            .any(|x| x.object == "main.default.user_countries" && x.privilege == "MODIFY")
    );
    // One table grant per non-view table (4) + catalog (1) + schema (2).
    assert_eq!(g.len(), 7, "{g:#?}");
}
