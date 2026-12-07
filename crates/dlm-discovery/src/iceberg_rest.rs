//! Iceberg REST catalog (open-api/rest-catalog-open-api.yaml in
//! apache/iceberg): `GET /v1/config`, `GET /v1/{prefix}/namespaces`
//! (recursively via `parent`), `GET /v1/{prefix}/namespaces/{ns}/tables` and
//! `GET /v1/{prefix}/namespaces/{ns}/tables/{table}` (loadTable) for the
//! `metadata-location`. Lists page with `pageToken` / `next-page-token`.
//! Multi-level namespaces are joined with the unit separator (0x1F) in
//! paths, as the spec says.

use crate::{Catalog, DiscoveredTable, Route, props};
use async_trait::async_trait;
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::table::{SourceFormat, TableLocator};
use dlm_model::{DlmError, Result};
use serde::Deserialize;
use serde_json::Value as Json;
use std::collections::BTreeMap;

/// Authentication for REST calls.
#[derive(Debug, Clone, Default)]
pub enum RestAuth {
    #[default]
    None,
    /// A static bearer token.
    Bearer(String),
    /// OAuth2 client credentials against `{uri}/v1/oauth/tokens` (or
    /// `oauth2-server-uri`).
    ClientCredentials {
        client_id: String,
        client_secret: String,
        scope: Option<String>,
        server_uri: Option<String>,
    },
}

/// Lists an Iceberg REST catalog. Read-only: only GETs (and the token POST).
#[derive(Debug, Clone)]
pub struct IcebergRestCatalog {
    uri: String,
    warehouse: Option<String>,
    auth: RestAuth,
    http: reqwest::Client,
    state: std::sync::Arc<tokio::sync::Mutex<RestState>>,
}

#[derive(Debug, Default)]
struct RestState {
    prefix: Option<Option<String>>,
    token: Option<String>,
}

fn http_err(op: &str, e: impl std::fmt::Display) -> DlmError {
    DlmError::Catalog(format!("iceberg rest {op}: {e}"))
}

/// Percent-encode a path segment (RFC 3986 unreserved kept).
pub(crate) fn encode_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[derive(Deserialize)]
struct ConfigResponse {
    #[serde(default)]
    overrides: BTreeMap<String, String>,
    #[serde(default)]
    defaults: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct NamespacesResponse {
    #[serde(default)]
    namespaces: Vec<Vec<String>>,
    #[serde(rename = "next-page-token", default)]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct TableIdentifier {
    namespace: Vec<String>,
    name: String,
}

#[derive(Deserialize)]
struct TablesResponse {
    #[serde(default)]
    identifiers: Vec<TableIdentifier>,
    #[serde(rename = "next-page-token", default)]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct LoadTableResponse {
    #[serde(rename = "metadata-location")]
    metadata_location: Option<String>,
    metadata: Json,
    #[serde(default)]
    config: BTreeMap<String, String>,
}

impl IcebergRestCatalog {
    pub fn new(uri: impl Into<String>) -> Self {
        IcebergRestCatalog {
            uri: uri.into().trim_end_matches('/').to_string(),
            warehouse: None,
            auth: RestAuth::None,
            http: reqwest::Client::new(),
            state: Default::default(),
        }
    }

    pub fn with_warehouse(mut self, w: impl Into<String>) -> Self {
        self.warehouse = Some(w.into());
        self
    }

    pub fn with_auth(mut self, auth: RestAuth) -> Self {
        self.auth = auth;
        self
    }

    async fn token(&self) -> Result<Option<String>> {
        match &self.auth {
            RestAuth::None => Ok(None),
            RestAuth::Bearer(t) => Ok(Some(t.clone())),
            RestAuth::ClientCredentials {
                client_id,
                client_secret,
                scope,
                server_uri,
            } => {
                let mut st = self.state.lock().await;
                if let Some(t) = &st.token {
                    return Ok(Some(t.clone()));
                }
                let url = server_uri
                    .clone()
                    .unwrap_or_else(|| format!("{}/v1/oauth/tokens", self.uri));
                let mut form = vec![
                    ("grant_type", "client_credentials".to_string()),
                    ("client_id", client_id.clone()),
                    ("client_secret", client_secret.clone()),
                ];
                form.push(("scope", scope.clone().unwrap_or_else(|| "catalog".into())));
                let body = form
                    .iter()
                    .map(|(k, v)| format!("{k}={}", encode_segment(v)))
                    .collect::<Vec<_>>()
                    .join("&");
                let resp = self
                    .http
                    .post(&url)
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(body)
                    .send()
                    .await
                    .map_err(|e| http_err("oauth token", e))?;
                let status = resp.status();
                let v: Json = resp.json().await.map_err(|e| http_err("oauth token", e))?;
                if !status.is_success() {
                    return Err(http_err("oauth token", format!("{status}: {v}")));
                }
                let t = v
                    .get("access_token")
                    .and_then(Json::as_str)
                    .ok_or_else(|| http_err("oauth token", "no access_token"))?
                    .to_string();
                st.token = Some(t.clone());
                Ok(Some(t))
            }
        }
    }

    async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        op: &str,
        url: &str,
        query: &[(&str, String)],
    ) -> Result<T> {
        let mut req = self.http.get(url).query(query);
        if let Some(t) = self.token().await? {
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

    /// `{uri}/v1/{prefix}` with the prefix from `/v1/config`.
    async fn base(&self) -> Result<String> {
        let prefix = {
            let st = self.state.lock().await;
            st.prefix.clone()
        };
        let prefix = match prefix {
            Some(p) => p,
            None => {
                let mut q = vec![];
                if let Some(w) = &self.warehouse {
                    q.push(("warehouse", w.clone()));
                }
                let c: ConfigResponse = self.get_json("config", &format!("{}/v1/config", self.uri), &q).await?;
                let p = c.overrides.get("prefix").or(c.defaults.get("prefix")).cloned();
                self.state.lock().await.prefix = Some(p.clone());
                p
            }
        };
        Ok(match prefix {
            Some(p) if !p.is_empty() => format!("{}/v1/{}", self.uri, p.trim_matches('/')),
            _ => format!("{}/v1", self.uri),
        })
    }

    async fn namespaces_under(&self, parent: Option<&[String]>) -> Result<Vec<Vec<String>>> {
        let base = self.base().await?;
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let mut q = vec![];
            if let Some(p) = parent {
                q.push(("parent", p.join("\u{1f}")));
            }
            if let Some(t) = &token {
                q.push(("pageToken", t.clone()));
            }
            let r: NamespacesResponse = self
                .get_json("list namespaces", &format!("{base}/namespaces"), &q)
                .await?;
            out.extend(r.namespaces);
            token = r.next_page_token.filter(|t| !t.is_empty());
            if token.is_none() {
                return Ok(out);
            }
        }
    }

    /// Load one table and build its locator.
    pub async fn load_table(&self, namespace: &[String], name: &str) -> Result<DiscoveredTable> {
        let base = self.base().await?;
        let url = format!(
            "{base}/namespaces/{}/tables/{}",
            encode_segment(&namespace.join("\u{1f}")),
            encode_segment(name)
        );
        let r: LoadTableResponse = self.get_json("load table", &url, &[]).await?;
        let ident = TableIdent::new(namespace.to_vec(), name);
        let location = r.metadata.get("location").and_then(Json::as_str);
        let (Some(location), Some(ml)) = (location, r.metadata_location.as_deref()) else {
            return Ok(DiscoveredTable {
                locator: TableLocator::new(ident, SourceFormat::Iceberg, ObjectUrl::parse("file:///")?),
                route: Route::Skip("loadTable gave no location / metadata-location (staged or view?)".into()),
                notes: vec![],
            });
        };
        let mut locator = TableLocator::new(ident, SourceFormat::Iceberg, ObjectUrl::parse(location)?);
        locator.metadata_location = Some(ObjectUrl::parse(ml)?);
        if let Some(Json::Object(p)) = r.metadata.get("properties") {
            for (k, v) in p {
                if let Some(s) = v.as_str() {
                    locator.properties.insert(k.clone(), s.to_string());
                }
            }
        }
        // Vended credentials and storage config (s3.*, adls.*, gcs.*) are
        // per-table config; keep them out of properties that end up in plans.
        let vended: Vec<&String> = r.config.keys().collect();
        let mut notes = vec![];
        if !vended.is_empty() {
            notes.push(format!(
                "loadTable returned {} config entries (vended credentials are not kept)",
                vended.len()
            ));
        }
        locator
            .properties
            .insert(props::DISCOVERED_BY.into(), "iceberg-rest".into());
        Ok(DiscoveredTable {
            locator,
            route: Route::Read,
            notes,
        })
    }
}

#[async_trait]
impl Catalog for IcebergRestCatalog {
    fn kind(&self) -> &'static str {
        "iceberg-rest"
    }

    async fn list_namespaces(&self) -> Result<Vec<Vec<String>>> {
        let mut out = vec![];
        let mut queue: Vec<Vec<String>> = self.namespaces_under(None).await?;
        let mut seen = std::collections::BTreeSet::new();
        while let Some(ns) = queue.pop() {
            if !seen.insert(ns.clone()) {
                continue;
            }
            // Catalogs without nested namespaces may ignore `parent` and
            // return the top level again; `seen` stops the loop.
            for child in self.namespaces_under(Some(&ns)).await.unwrap_or_default() {
                if child.len() > ns.len() && child.starts_with(&ns) {
                    queue.push(child);
                }
            }
            out.push(ns);
        }
        out.sort();
        Ok(out)
    }

    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<DiscoveredTable>> {
        let base = self.base().await?;
        let url = format!("{base}/namespaces/{}/tables", encode_segment(&namespace.join("\u{1f}")));
        let mut ids = vec![];
        let mut token: Option<String> = None;
        loop {
            let mut q = vec![];
            if let Some(t) = &token {
                q.push(("pageToken", t.clone()));
            }
            let r: TablesResponse = self.get_json("list tables", &url, &q).await?;
            ids.extend(r.identifiers);
            token = r.next_page_token.filter(|t| !t.is_empty());
            if token.is_none() {
                break;
            }
        }
        let mut out = vec![];
        for id in ids {
            out.push(self.load_table(&id.namespace, &id.name).await?);
        }
        Ok(out)
    }
}
