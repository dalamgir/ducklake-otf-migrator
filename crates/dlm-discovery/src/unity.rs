//! Unity Catalog REST (unitycatalog/unitycatalog api/all.yaml, the same
//! paths Databricks serves): `GET /api/2.1/unity-catalog/catalogs`,
//! `/schemas?catalog_name=`, `/tables?catalog_name=&schema_name=` (all paged
//! by `page_token` / `next_page_token`), and
//! `/permissions/{securable_type}/{full_name}` for the ACL report.
//!
//! `data_source_format` decides the reader: DELTA → Delta, ICEBERG →
//! Iceberg, PARQUET → Hive (catalog-less partitions, typed by the columns'
//! `partition_index`), CSV/JSON/AVRO/ORC/TEXT → rewrite, anything else
//! skipped. Views and streaming tables are skipped.

use crate::hive_types::HiveColumn;
use crate::iceberg_rest::encode_segment;
use crate::{Catalog, DiscoveredTable, Grant, Route, props};
use async_trait::async_trait;
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::table::{SourceFormat, TableLocator};
use dlm_model::{DlmError, Result};
use serde::Deserialize;
use std::collections::BTreeMap;

const API: &str = "api/2.1/unity-catalog";

/// Lists a Unity Catalog. Read-only.
#[derive(Debug, Clone)]
pub struct UnityCatalog {
    base: String,
    token: Option<String>,
    http: reqwest::Client,
    /// Only these catalogs, all when empty.
    catalogs: Vec<String>,
}

#[derive(Deserialize)]
struct Named {
    name: String,
}

#[derive(Deserialize)]
struct CatalogsResponse {
    #[serde(default)]
    catalogs: Vec<Named>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct SchemasResponse {
    #[serde(default)]
    schemas: Vec<Named>,
    #[serde(default)]
    next_page_token: Option<String>,
}

/// A table as Unity returns it (the fields we use).
#[derive(Debug, Clone, Deserialize)]
pub struct UnityTable {
    pub name: String,
    #[serde(default)]
    pub catalog_name: String,
    #[serde(default)]
    pub schema_name: String,
    #[serde(default)]
    pub table_type: Option<String>,
    #[serde(default)]
    pub data_source_format: Option<String>,
    #[serde(default)]
    pub storage_location: Option<String>,
    #[serde(default)]
    pub columns: Vec<UnityColumn>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UnityColumn {
    pub name: String,
    #[serde(default)]
    pub type_text: Option<String>,
    #[serde(default)]
    pub type_name: Option<String>,
    #[serde(default)]
    pub position: Option<i64>,
    #[serde(default)]
    pub partition_index: Option<i64>,
    #[serde(default)]
    pub comment: Option<String>,
}

#[derive(Deserialize)]
struct TablesResponse {
    #[serde(default)]
    tables: Vec<UnityTable>,
    #[serde(default)]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct PermissionsResponse {
    #[serde(default)]
    privilege_assignments: Vec<PrivilegeAssignment>,
}

#[derive(Deserialize)]
struct PrivilegeAssignment {
    principal: String,
    #[serde(default)]
    privileges: Vec<serde_json::Value>,
}

fn http_err(op: &str, e: impl std::fmt::Display) -> DlmError {
    DlmError::Catalog(format!("unity {op}: {e}"))
}

impl UnityCatalog {
    /// `base` is the server root, e.g. `http://localhost:8080` or a
    /// Databricks workspace URL.
    pub fn new(base: impl Into<String>) -> Self {
        UnityCatalog {
            base: base.into().trim_end_matches('/').to_string(),
            token: None,
            http: reqwest::Client::new(),
            catalogs: vec![],
        }
    }

    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    pub fn with_catalogs(mut self, catalogs: Vec<String>) -> Self {
        self.catalogs = catalogs;
        self
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, op: &str, path: &str, query: &[(&str, String)]) -> Result<T> {
        let mut req = self.http.get(format!("{}/{API}/{path}", self.base)).query(query);
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        let resp = req.send().await.map_err(|e| http_err(op, e))?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| http_err(op, e))?;
        if !status.is_success() {
            return Err(http_err(op, format!("{status}: {text}")));
        }
        serde_json::from_str(&text).map_err(|e| http_err(op, format!("{e}: {text}")))
    }

    async fn list_catalogs(&self) -> Result<Vec<String>> {
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let mut q = vec![];
            if let Some(t) = &token {
                q.push(("page_token", t.clone()));
            }
            let r: CatalogsResponse = self.get("list catalogs", "catalogs", &q).await?;
            out.extend(r.catalogs.into_iter().map(|c| c.name));
            token = r.next_page_token.filter(|t| !t.is_empty());
            if token.is_none() {
                return Ok(out);
            }
        }
    }

    async fn list_schemas(&self, catalog: &str) -> Result<Vec<String>> {
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let mut q = vec![("catalog_name", catalog.to_string())];
            if let Some(t) = &token {
                q.push(("page_token", t.clone()));
            }
            let r: SchemasResponse = self.get("list schemas", "schemas", &q).await?;
            out.extend(r.schemas.into_iter().map(|c| c.name));
            token = r.next_page_token.filter(|t| !t.is_empty());
            if token.is_none() {
                return Ok(out);
            }
        }
    }

    async fn permissions(&self, securable: &str, full_name: &str) -> Result<Vec<Grant>> {
        let r: PermissionsResponse = self
            .get(
                "permissions",
                &format!("permissions/{securable}/{}", encode_segment(full_name)),
                &[],
            )
            .await?;
        let mut out = vec![];
        for a in r.privilege_assignments {
            for p in a.privileges {
                // OSS returns strings; Databricks' effective permissions
                // return {"privilege": ..., "inherited_from_name": ...}.
                let privilege = match &p {
                    serde_json::Value::String(s) => s.clone(),
                    other => other
                        .get("privilege")
                        .and_then(|v| v.as_str())
                        .unwrap_or("?")
                        .to_string(),
                };
                out.push(Grant {
                    principal: a.principal.clone(),
                    object_type: securable.to_string(),
                    object: full_name.to_string(),
                    privilege,
                    grantable: false,
                    source: "unity".into(),
                });
            }
        }
        Ok(out)
    }
}

/// Map a Unity table to a discovered table.
pub fn discovered_from_unity(t: &UnityTable) -> Result<DiscoveredTable> {
    let ident = TableIdent::new([t.catalog_name.clone(), t.schema_name.clone()], t.name.clone());
    let fmt = t.data_source_format.clone().unwrap_or_default().to_ascii_uppercase();
    let ttype = t.table_type.clone().unwrap_or_default().to_ascii_uppercase();
    let skip = |reason: String| -> Result<DiscoveredTable> {
        Ok(DiscoveredTable {
            locator: TableLocator::new(ident.clone(), SourceFormat::Hive, ObjectUrl::parse("file:///")?),
            route: Route::Skip(reason),
            notes: vec![],
        })
    };
    if ttype.contains("VIEW") || ttype.contains("STREAMING") {
        return skip(format!("{ttype} is not a table with files"));
    }
    let Some(loc) = t.storage_location.as_deref().filter(|l| !l.is_empty()) else {
        return skip("no storage_location".into());
    };
    let (format, route) = match fmt.as_str() {
        "DELTA" => (SourceFormat::Delta, Route::Read),
        "ICEBERG" => (SourceFormat::Iceberg, Route::Read),
        "HUDI" => (SourceFormat::Hudi, Route::Read),
        "PARQUET" => (SourceFormat::Hive, Route::Read),
        "CSV" | "JSON" | "AVRO" | "ORC" | "TEXT" => (
            SourceFormat::Hive,
            Route::Rewrite(format!("{} files", fmt.to_ascii_lowercase())),
        ),
        other => return skip(format!("data_source_format {other} is not supported")),
    };
    let mut locator = TableLocator::new(ident, format, ObjectUrl::parse(loc)?);
    locator.properties = t.properties.clone();
    locator.properties.insert(props::DISCOVERED_BY.into(), "unity".into());
    if let Some(ml) = t.properties.get("metadata_location") {
        if format == SourceFormat::Iceberg {
            locator.metadata_location = Some(ObjectUrl::parse(ml)?);
        }
    }
    if format == SourceFormat::Hive {
        let mut cols: Vec<&UnityColumn> = t.columns.iter().collect();
        cols.sort_by_key(|c| c.position.unwrap_or(i64::MAX));
        let hc = |c: &UnityColumn| HiveColumn {
            name: c.name.to_ascii_lowercase(),
            ty: c
                .type_text
                .clone()
                .or_else(|| c.type_name.clone())
                .unwrap_or_else(|| "string".into()),
            comment: c.comment.clone(),
        };
        let data: Vec<HiveColumn> = cols
            .iter()
            .filter(|c| c.partition_index.is_none())
            .map(|c| hc(c))
            .collect();
        let mut parts: Vec<&&UnityColumn> = cols.iter().filter(|c| c.partition_index.is_some()).collect();
        parts.sort_by_key(|c| c.partition_index);
        let keys: Vec<HiveColumn> = parts.iter().map(|c| hc(c)).collect();
        locator
            .properties
            .insert(props::COLUMNS.into(), serde_json::to_string(&data)?);
        locator
            .properties
            .insert(props::PARTITION_KEYS.into(), serde_json::to_string(&keys)?);
        locator
            .properties
            .insert(props::INPUT_FORMAT.into(), fmt.to_ascii_lowercase());
    }
    if !ttype.is_empty() {
        locator.properties.insert(props::TABLE_TYPE.into(), ttype);
    }
    Ok(DiscoveredTable {
        locator,
        route,
        notes: vec![],
    })
}

#[async_trait]
impl Catalog for UnityCatalog {
    fn kind(&self) -> &'static str {
        "unity"
    }

    async fn list_namespaces(&self) -> Result<Vec<Vec<String>>> {
        let catalogs = if self.catalogs.is_empty() {
            self.list_catalogs().await?
        } else {
            self.catalogs.clone()
        };
        let mut out = vec![];
        for c in catalogs {
            for s in self.list_schemas(&c).await? {
                out.push(vec![c.clone(), s]);
            }
        }
        Ok(out)
    }

    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<DiscoveredTable>> {
        let [catalog, schema] = namespace else {
            return Err(DlmError::Config(format!(
                "unity namespaces are catalog.schema, got {namespace:?}"
            )));
        };
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let mut q = vec![("catalog_name", catalog.clone()), ("schema_name", schema.clone())];
            if let Some(t) = &token {
                q.push(("page_token", t.clone()));
            }
            let r: TablesResponse = self.get("list tables", "tables", &q).await?;
            for t in &r.tables {
                out.push(discovered_from_unity(t)?);
            }
            token = r.next_page_token.filter(|t| !t.is_empty());
            if token.is_none() {
                return Ok(out);
            }
        }
    }

    async fn grants(&self) -> Result<Vec<Grant>> {
        let mut out = vec![];
        let catalogs = if self.catalogs.is_empty() {
            self.list_catalogs().await?
        } else {
            self.catalogs.clone()
        };
        for c in catalogs {
            out.extend(self.permissions("catalog", &c).await?);
            for s in self.list_schemas(&c).await? {
                let ns = vec![c.clone(), s.clone()];
                out.extend(self.permissions("schema", &format!("{c}.{s}")).await?);
                for t in self.list_tables(&ns).await? {
                    if matches!(t.route, Route::Skip(_)) {
                        continue;
                    }
                    out.extend(self.permissions("table", &t.locator.ident.to_string()).await?);
                }
            }
        }
        Ok(out)
    }
}
