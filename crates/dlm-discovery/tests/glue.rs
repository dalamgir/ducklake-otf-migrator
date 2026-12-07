//! Glue and Lake Formation against recorded JSON responses served by a local
//! wiremock server (the SDK's awsJson1.1 / restJson1 wire format).

use dlm_discovery::glue::GlueCatalog;
use dlm_discovery::{Catalog, DiscoverOptions, Route, discover_all, props};
use dlm_model::table::SourceFormat;
use dlm_model::value::Value;
use serde_json::json;
use std::path::Path;
use wiremock::matchers::{body_partial_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn fixture(name: &str) -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/glue")
            .join(name),
    )
    .unwrap()
}

fn reply(name: &str) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .insert_header("content-type", "application/x-amz-json-1.1")
        .set_body_string(fixture(name))
}

async fn glue_op(server: &MockServer, op: &str, body: serde_json::Value, file: &str, priority: u8) {
    Mock::given(method("POST"))
        .and(header("x-amz-target", format!("AWSGlue.{op}").as_str()))
        .and(body_partial_json(body))
        .respond_with(reply(file))
        .with_priority(priority)
        .mount(server)
        .await;
}

async fn catalog(server: &MockServer) -> GlueCatalog {
    use aws_sdk_glue::config::{BehaviorVersion, Credentials, Region};
    let glue = aws_sdk_glue::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(server.uri())
        .credentials_provider(Credentials::new("AKID", "SECRET", None, None, "test"))
        .retry_config(aws_sdk_glue::config::retry::RetryConfig::disabled())
        .build();
    let lf = aws_sdk_lakeformation::Config::builder()
        .behavior_version(aws_sdk_lakeformation::config::BehaviorVersion::latest())
        .region(aws_sdk_lakeformation::config::Region::new("us-east-1"))
        .endpoint_url(server.uri())
        .credentials_provider(aws_sdk_lakeformation::config::Credentials::new(
            "AKID", "SECRET", None, None, "test",
        ))
        .build();
    GlueCatalog::new(aws_sdk_glue::Client::from_conf(glue))
        .with_lakeformation(aws_sdk_lakeformation::Client::from_conf(lf))
}

async fn server() -> MockServer {
    let s = MockServer::start().await;
    glue_op(
        &s,
        "GetDatabases",
        json!({"NextToken": "db-page-2"}),
        "get_databases_2.json",
        1,
    )
    .await;
    glue_op(&s, "GetDatabases", json!({}), "get_databases_1.json", 5).await;
    glue_op(
        &s,
        "GetTables",
        json!({"DatabaseName": "sales", "NextToken": "tables-page-2"}),
        "get_tables_sales_2.json",
        1,
    )
    .await;
    glue_op(
        &s,
        "GetTables",
        json!({"DatabaseName": "sales"}),
        "get_tables_sales_1.json",
        5,
    )
    .await;
    Mock::given(method("POST"))
        .and(header("x-amz-target", "AWSGlue.GetTables"))
        .and(body_partial_json(json!({"DatabaseName": "empty_db"})))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/x-amz-json-1.1")
                .set_body_string("{\"TableList\": []}"),
        )
        .mount(&s)
        .await;
    glue_op(
        &s,
        "GetPartitions",
        json!({"TableName": "orders", "NextToken": "parts-page-2"}),
        "get_partitions_orders_2.json",
        1,
    )
    .await;
    glue_op(
        &s,
        "GetPartitions",
        json!({"DatabaseName": "sales", "TableName": "orders"}),
        "get_partitions_orders_1.json",
        5,
    )
    .await;
    Mock::given(method("POST"))
        .and(path("/ListPermissions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/json")
                .set_body_string(fixture("list_permissions.json")),
        )
        .mount(&s)
        .await;
    s
}

#[tokio::test]
async fn lists_databases_tables_and_typed_partitions_across_pages() {
    let s = server().await;
    let glue = catalog(&s).await;
    assert_eq!(
        glue.list_namespaces().await.unwrap(),
        vec![vec!["sales".to_string()], vec!["empty_db".to_string()]]
    );
    let report = discover_all(
        &glue,
        &DiscoverOptions {
            with_grants: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    let names: Vec<String> = report.tables.iter().map(|t| t.locator.ident.to_string()).collect();
    assert_eq!(
        names,
        [
            "sales.orders",
            "sales.events_iceberg",
            "sales.customers_delta",
            "sales.acid_orders",
            "sales.legacy_orc",
            "sales.orders_view"
        ]
    );
    let t = |n: &str| report.tables.iter().find(|t| t.locator.ident.name == n).unwrap();

    // Hive Parquet table: columns, keys and typed partitions from 2 pages.
    let orders = t("orders");
    assert_eq!(orders.locator.format, SourceFormat::Hive);
    assert_eq!(orders.route, Route::Read);
    assert_eq!(orders.locator.location.as_str(), "s3://lake/sales/orders");
    let cols: serde_json::Value = serde_json::from_str(&orders.locator.properties[props::COLUMNS]).unwrap();
    assert_eq!(cols[1]["name"], "amount", "Hive names are lowercased");
    assert_eq!(cols[1]["type"], "decimal(12,2)");
    let keys: serde_json::Value = serde_json::from_str(&orders.locator.properties[props::PARTITION_KEYS]).unwrap();
    assert_eq!(keys[0]["type"], "date");
    let parts = orders.locator.hive_partitions.as_ref().unwrap();
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[0].values, vec![Value::Date(19723), Value::String("eu".into())]);
    assert_eq!(parts[1].values[1], Value::Null, "__HIVE_DEFAULT_PARTITION__ is NULL");
    assert_eq!(parts[2].location.as_str(), "s3://archive/orders-2024-01-03-us");
    assert!(parts[0].input_format.as_deref().unwrap().contains("Parquet"));

    let ice = t("events_iceberg");
    assert_eq!(ice.locator.format, SourceFormat::Iceberg);
    assert_eq!(
        ice.locator.metadata_location.as_ref().unwrap().as_str(),
        "s3://lake/sales/events/metadata/00003-abc.metadata.json"
    );
    assert!(ice.locator.hive_partitions.is_none());

    let delta = t("customers_delta");
    assert_eq!(delta.locator.format, SourceFormat::Delta);
    assert_eq!(delta.locator.location.as_str(), "s3://lake/sales/customers");

    let acid = t("acid_orders");
    assert_eq!(acid.locator.format, SourceFormat::Hive);
    assert!(matches!(&acid.route, Route::Rewrite(r) if r.contains("ACID")));
    assert_eq!(acid.locator.properties["transactional"], "true");

    assert!(matches!(&t("legacy_orc").route, Route::Rewrite(r) if r.contains("orc")));
    assert!(matches!(&t("orders_view").route, Route::Skip(_)));

    // Lake Formation grants.
    let g = &report.grants;
    assert_eq!(g.len(), 4, "{g:#?}");
    let sel = g
        .iter()
        .find(|x| x.privilege == "SELECT" && x.object_type == "table")
        .unwrap();
    assert!(sel.grantable);
    assert_eq!(sel.object, "sales.orders");
    assert!(
        g.iter()
            .any(|x| x.object_type == "database" && x.privilege == "ALL" && !x.grantable)
    );
    assert!(
        g.iter()
            .any(|x| x.object_type == "columns" && x.object == "sales.orders(id,amount)")
    );
    let csv = dlm_discovery::render_acl_csv(g);
    assert!(csv.starts_with("principal,object_type,object,privilege,grantable,source\n"));
}

#[tokio::test]
async fn service_errors_surface_as_catalog_errors() {
    let s = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(400)
                .insert_header("content-type", "application/x-amz-json-1.1")
                .set_body_string("{\"__type\":\"AccessDeniedException\",\"Message\":\"nope\"}"),
        )
        .mount(&s)
        .await;
    let glue = catalog(&s).await;
    let e = glue.list_namespaces().await.unwrap_err().to_string();
    assert!(e.contains("GetDatabases") && e.contains("AccessDenied"), "{e}");
}
