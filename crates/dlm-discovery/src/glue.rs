//! AWS Glue Data Catalog: GetDatabases, GetTables, GetPartitions (all
//! paginated by `NextToken`), and Lake Formation ListPermissions for the ACL
//! report.

use crate::classify::{CatalogTableInfo, discovered_from_catalog};
use crate::hive_types::HiveColumn;
use crate::{Catalog, DiscoveredTable, Grant, RawPartition, Route, typed_partitions};
use async_trait::async_trait;
use aws_sdk_glue::types::{Column, StorageDescriptor, Table};
use dlm_model::ids::TableIdent;
use dlm_model::table::SourceFormat;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Lists a Glue Data Catalog. Read-only.
#[derive(Clone)]
pub struct GlueCatalog {
    glue: aws_sdk_glue::Client,
    lakeformation: Option<aws_sdk_lakeformation::Client>,
    catalog_id: Option<String>,
    probe: Option<Arc<Storage>>,
}

impl std::fmt::Debug for GlueCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlueCatalog")
            .field("catalog_id", &self.catalog_id)
            .finish()
    }
}

fn aws_err(op: &str, e: impl std::fmt::Display) -> DlmError {
    DlmError::Catalog(format!("glue {op}: {e}"))
}

impl GlueCatalog {
    pub fn new(glue: aws_sdk_glue::Client) -> Self {
        GlueCatalog {
            glue,
            lakeformation: None,
            catalog_id: None,
            probe: None,
        }
    }

    /// Clients from the default AWS credential chain. `endpoint_url` points
    /// both clients somewhere else (tests, VPC endpoints).
    pub async fn from_env(region: Option<String>, endpoint_url: Option<String>) -> Self {
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
        if let Some(r) = region {
            loader = loader.region(aws_config::Region::new(r));
        }
        if let Some(e) = endpoint_url {
            loader = loader.endpoint_url(e);
        }
        let conf = loader.load().await;
        GlueCatalog::new(aws_sdk_glue::Client::new(&conf)).with_lakeformation(aws_sdk_lakeformation::Client::new(&conf))
    }

    /// Lake Formation client for [`Catalog::grants`].
    pub fn with_lakeformation(mut self, lf: aws_sdk_lakeformation::Client) -> Self {
        self.lakeformation = Some(lf);
        self
    }

    /// Another account's catalog.
    pub fn with_catalog_id(mut self, id: impl Into<String>) -> Self {
        self.catalog_id = Some(id.into());
        self
    }

    /// Probe each plain Hive table's location for Delta/Hudi/Iceberg markers.
    pub fn with_marker_probe(mut self, storage: Arc<Storage>) -> Self {
        self.probe = Some(storage);
        self
    }

    async fn get_tables(&self, db: &str) -> Result<Vec<Table>> {
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let resp = self
                .glue
                .get_tables()
                .set_catalog_id(self.catalog_id.clone())
                .database_name(db)
                .set_next_token(token.clone())
                .send()
                .await
                .map_err(|e| aws_err("GetTables", aws_sdk_glue::error::DisplayErrorContext(e)))?;
            out.extend(resp.table_list().iter().cloned());
            token = resp.next_token().filter(|t| !t.is_empty()).map(str::to_string);
            if token.is_none() {
                return Ok(out);
            }
        }
    }

    async fn get_partitions(&self, db: &str, table: &str) -> Result<Vec<RawPartition>> {
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let resp = self
                .glue
                .get_partitions()
                .set_catalog_id(self.catalog_id.clone())
                .database_name(db)
                .table_name(table)
                .set_next_token(token.clone())
                .send()
                .await
                .map_err(|e| aws_err("GetPartitions", aws_sdk_glue::error::DisplayErrorContext(e)))?;
            for p in resp.partitions() {
                let sd = p.storage_descriptor();
                out.push(RawPartition {
                    values: p.values().to_vec(),
                    location: sd.and_then(|s| s.location()).unwrap_or("").to_string(),
                    input_format: sd.and_then(|s| s.input_format()).map(str::to_string),
                });
            }
            token = resp.next_token().filter(|t| !t.is_empty()).map(str::to_string);
            if token.is_none() {
                return Ok(out);
            }
        }
    }
}

fn columns(cols: &[Column]) -> Vec<HiveColumn> {
    cols.iter()
        .map(|c| HiveColumn {
            name: c.name().to_ascii_lowercase(),
            ty: c.r#type().unwrap_or("string").to_string(),
            comment: c.comment().map(str::to_string),
        })
        .collect()
}

fn to_btree(m: Option<&HashMap<String, String>>) -> BTreeMap<String, String> {
    m.map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default()
}

/// The catalog-neutral view of a Glue table.
pub fn table_info(t: &Table) -> (CatalogTableInfo, Vec<HiveColumn>, Vec<HiveColumn>) {
    let sd: Option<&StorageDescriptor> = t.storage_descriptor();
    let info = CatalogTableInfo {
        table_type: t.table_type().map(str::to_string),
        parameters: to_btree(t.parameters()),
        input_format: sd.and_then(|s| s.input_format()).map(str::to_string),
        serde_library: sd
            .and_then(|s| s.serde_info())
            .and_then(|s| s.serialization_library())
            .map(str::to_string),
        serde_parameters: to_btree(sd.and_then(|s| s.serde_info()).and_then(|s| s.parameters())),
        location: sd.and_then(|s| s.location()).map(str::to_string),
    };
    let cols = sd.map(|s| columns(s.columns())).unwrap_or_default();
    (info, cols, columns(t.partition_keys()))
}

#[async_trait]
impl Catalog for GlueCatalog {
    fn kind(&self) -> &'static str {
        "glue"
    }

    async fn list_namespaces(&self) -> Result<Vec<Vec<String>>> {
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let resp = self
                .glue
                .get_databases()
                .set_catalog_id(self.catalog_id.clone())
                .set_next_token(token.clone())
                .send()
                .await
                .map_err(|e| aws_err("GetDatabases", aws_sdk_glue::error::DisplayErrorContext(e)))?;
            out.extend(resp.database_list().iter().map(|d| vec![d.name().to_string()]));
            token = resp.next_token().filter(|t| !t.is_empty()).map(str::to_string);
            if token.is_none() {
                return Ok(out);
            }
        }
    }

    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<DiscoveredTable>> {
        let db = namespace.join(".");
        let mut out = vec![];
        for t in self.get_tables(&db).await? {
            let (info, cols, keys) = table_info(&t);
            let ident = TableIdent::new([db.clone()], t.name());
            let mut d = discovered_from_catalog(ident, &info, &cols, &keys, "glue", self.probe.as_deref()).await?;
            if d.locator.format == SourceFormat::Hive && !matches!(d.route, Route::Skip(_)) {
                let raw = if keys.is_empty() {
                    vec![]
                } else {
                    self.get_partitions(&db, t.name()).await?
                };
                let mut notes = vec![];
                d.locator.hive_partitions = Some(typed_partitions(&keys, raw, &mut notes));
                d.notes.extend(notes);
            }
            out.push(d);
        }
        Ok(out)
    }

    async fn grants(&self) -> Result<Vec<Grant>> {
        let Some(lf) = &self.lakeformation else {
            return Ok(vec![]);
        };
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let resp = lf
                .list_permissions()
                .set_catalog_id(self.catalog_id.clone())
                .set_next_token(token.clone())
                .send()
                .await
                .map_err(|e| {
                    DlmError::Catalog(format!(
                        "lakeformation ListPermissions: {}",
                        aws_sdk_lakeformation::error::DisplayErrorContext(e)
                    ))
                })?;
            for p in resp.principal_resource_permissions() {
                out.extend(lf_grants(p));
            }
            token = resp.next_token().filter(|t| !t.is_empty()).map(str::to_string);
            if token.is_none() {
                return Ok(out);
            }
        }
    }
}

/// One Lake Formation permission entry as grant rows.
pub fn lf_grants(p: &aws_sdk_lakeformation::types::PrincipalResourcePermissions) -> Vec<Grant> {
    let principal = p
        .principal()
        .and_then(|x| x.data_lake_principal_identifier())
        .unwrap_or("?")
        .to_string();
    let (object_type, object) = match p.resource() {
        Some(r) => {
            if let Some(t) = r.table_with_columns() {
                let cols = if t.column_names().is_empty() {
                    "*".to_string()
                } else {
                    t.column_names().join(",")
                };
                (
                    "columns".to_string(),
                    format!("{}.{}({cols})", t.database_name(), t.name()),
                )
            } else if let Some(t) = r.table() {
                let name = t.name().unwrap_or("*");
                ("table".to_string(), format!("{}.{name}", t.database_name()))
            } else if let Some(d) = r.database() {
                ("database".to_string(), d.name().to_string())
            } else if let Some(l) = r.data_location() {
                ("data_location".to_string(), l.resource_arn().to_string())
            } else if let Some(c) = r.catalog() {
                ("catalog".to_string(), c.id().unwrap_or("default").to_string())
            } else {
                ("other".to_string(), format!("{r:?}"))
            }
        }
        None => ("other".to_string(), "?".to_string()),
    };
    let grantable: Vec<&str> = p.permissions_with_grant_option().iter().map(|g| g.as_str()).collect();
    p.permissions()
        .iter()
        .map(|perm| Grant {
            principal: principal.clone(),
            object_type: object_type.clone(),
            object: object.clone(),
            privilege: perm.as_str().to_string(),
            grantable: grantable.contains(&perm.as_str()),
            source: "lakeformation".into(),
        })
        .collect()
}
