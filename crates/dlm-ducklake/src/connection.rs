//! Catalog connections: URL parsing, backend selection, spec detection and
//! the catalog's real column lists.

use crate::backend::postgres::PostgresBackend;
use crate::backend::sqlite::SqliteBackend;
use crate::backend::{BackendKind, CatalogBackend, ColumnInfo};
use crate::spec::{CatalogTable, ColSpec, SpecAdapter, adapter_for};
use dlm_model::spec::SpecVersion;
use dlm_model::{DlmError, Result};
use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;

/// Where the catalog database is. Parsed from
/// `postgres:<libpq DSN>`, `postgres://...`/`postgresql://...`, or
/// `sqlite:<path>`; an optional leading `ducklake:` is accepted.
#[derive(Clone, PartialEq, Eq)]
pub enum CatalogUrl {
    Postgres { dsn: String },
    Sqlite { path: PathBuf },
}

impl CatalogUrl {
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        let s = s.strip_prefix("ducklake:").unwrap_or(s);
        if s.starts_with("postgres://") || s.starts_with("postgresql://") {
            return Ok(CatalogUrl::Postgres { dsn: s.to_string() });
        }
        if let Some(rest) = s.strip_prefix("postgres:").or_else(|| s.strip_prefix("postgresql:")) {
            if rest.trim().is_empty() {
                return Err(DlmError::Config("postgres catalog URL has an empty DSN".into()));
            }
            return Ok(CatalogUrl::Postgres { dsn: rest.to_string() });
        }
        if let Some(rest) = s.strip_prefix("sqlite:") {
            let rest = rest.strip_prefix("//").unwrap_or(rest);
            if rest.is_empty() {
                return Err(DlmError::Config("sqlite catalog URL has an empty path".into()));
            }
            return Ok(CatalogUrl::Sqlite {
                path: PathBuf::from(rest),
            });
        }
        Err(DlmError::Config(format!(
            "unsupported catalog URL '{}': expected postgres:<dsn> or sqlite:<path>",
            redact(s)
        )))
    }

    pub fn kind(&self) -> BackendKind {
        match self {
            CatalogUrl::Postgres { .. } => BackendKind::Postgres,
            CatalogUrl::Sqlite { .. } => BackendKind::Sqlite,
        }
    }

    /// The URL with any password replaced by `***`, safe to log.
    pub fn redacted(&self) -> String {
        match self {
            CatalogUrl::Postgres { dsn } => format!("postgres:{}", redact(dsn)),
            CatalogUrl::Sqlite { path } => format!("sqlite:{}", path.display()),
        }
    }

    /// The `ducklake:...` string for an ATTACH. Contains the password: never
    /// log it.
    pub fn attach_string(&self) -> String {
        match self {
            CatalogUrl::Postgres { dsn } => format!("ducklake:postgres:{dsn}"),
            CatalogUrl::Sqlite { path } => format!("ducklake:sqlite:{}", path.display()),
        }
    }

    /// The password, if the DSN carries one (to scrub it from tool output).
    pub(crate) fn secret(&self) -> Option<String> {
        match self {
            CatalogUrl::Postgres { dsn } => password_of(dsn),
            CatalogUrl::Sqlite { .. } => None,
        }
    }
}

impl fmt::Debug for CatalogUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.redacted())
    }
}

impl fmt::Display for CatalogUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.redacted())
    }
}

fn password_of(dsn: &str) -> Option<String> {
    if let Some(rest) = dsn.split_once("://").map(|(_, r)| r) {
        let auth = rest.split(['/', '?']).next()?.rsplit_once('@')?.0;
        return auth
            .split_once(':')
            .map(|(_, p)| p.to_string())
            .filter(|p| !p.is_empty());
    }
    for (k, v) in dsn_pairs(dsn) {
        if k == "password" {
            return Some(v);
        }
    }
    None
}

/// key=value pairs of a libpq DSN (values may be single-quoted).
pub(crate) fn dsn_pairs(dsn: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut chars = dsn.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let mut key = String::new();
        while let Some(&c) = chars.peek() {
            if c == '=' || c.is_whitespace() {
                break;
            }
            key.push(c);
            chars.next();
        }
        if key.is_empty() {
            break;
        }
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        if chars.peek() != Some(&'=') {
            out.push((key, String::new()));
            continue;
        }
        chars.next();
        while chars.peek().is_some_and(|c| c.is_whitespace()) {
            chars.next();
        }
        let mut val = String::new();
        if chars.peek() == Some(&'\'') {
            chars.next();
            while let Some(c) = chars.next() {
                match c {
                    '\\' => {
                        if let Some(n) = chars.next() {
                            val.push(n);
                        }
                    }
                    '\'' => break,
                    c => val.push(c),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c.is_whitespace() {
                    break;
                }
                val.push(c);
                chars.next();
            }
        }
        out.push((key, val));
    }
    out
}

/// Replace passwords in a DSN or URL with `***`.
pub fn redact(dsn: &str) -> String {
    if let Some((scheme, rest)) = dsn.split_once("://") {
        let end = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, tail) = rest.split_at(end);
        if let Some((auth, host)) = authority.rsplit_once('@')
            && let Some((user, _)) = auth.split_once(':')
        {
            return format!("{scheme}://{user}:***@{host}{tail}");
        }
        return dsn.to_string();
    }
    dsn_pairs(dsn)
        .into_iter()
        .map(|(k, v)| {
            if k == "password" {
                format!("{k}=***")
            } else {
                format!("{k}={v}")
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Scrub `secret` from a message.
pub(crate) fn scrub(msg: &str, secret: Option<&str>) -> String {
    match secret {
        Some(s) if !s.is_empty() => msg.replace(s, "***"),
        _ => msg.to_string(),
    }
}

/// How to reach a catalog: URL plus the Postgres metadata schema.
#[derive(Clone, PartialEq, Eq)]
pub struct CatalogConfig {
    pub url: CatalogUrl,
    /// Postgres schema holding the `ducklake_*` tables (DuckLake's
    /// METADATA_SCHEMA); defaults to the connection's current schema.
    pub metadata_schema: Option<String>,
}

impl fmt::Debug for CatalogConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogConfig")
            .field("url", &self.url)
            .field("metadata_schema", &self.metadata_schema)
            .finish()
    }
}

impl CatalogConfig {
    pub fn parse(url: &str, metadata_schema: Option<&str>) -> Result<Self> {
        Ok(CatalogConfig {
            url: CatalogUrl::parse(url)?,
            metadata_schema: metadata_schema.map(str::to_string),
        })
    }

    /// Open a raw backend connection (no catalog checks).
    pub async fn open_backend(&self) -> Result<Box<dyn CatalogBackend>> {
        match &self.url {
            CatalogUrl::Postgres { dsn } => Ok(Box::new(
                PostgresBackend::connect(dsn, self.metadata_schema.as_deref())
                    .await
                    .map_err(|e| DlmError::Catalog(scrub(&e.to_string(), self.url.secret().as_deref())))?,
            )),
            CatalogUrl::Sqlite { path } => Ok(Box::new(SqliteBackend::open(path)?)),
        }
    }
}

/// A connection to an initialised DuckLake catalog, with its spec adapter
/// and the columns the writer will write per catalog table.
pub struct CatalogConnection {
    pub(crate) backend: Box<dyn CatalogBackend>,
    pub(crate) config: CatalogConfig,
    pub(crate) adapter: Box<dyn SpecAdapter>,
    /// Writable columns per catalog table: the adapter's list intersected
    /// with the catalog's real columns, in the adapter's order.
    pub(crate) columns: HashMap<CatalogTable, Vec<ColumnInfo>>,
    pub(crate) version: String,
    pub(crate) data_path: String,
}

impl fmt::Debug for CatalogConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogConnection")
            .field("catalog", &self.config)
            .field("version", &self.version)
            .field("data_path", &self.data_path)
            .finish()
    }
}

impl CatalogConnection {
    /// Connect from a URL (`postgres:<dsn>` or `sqlite:<path>`).
    pub async fn connect(url: &str, metadata_schema: Option<&str>) -> Result<Self> {
        Self::open(CatalogConfig::parse(url, metadata_schema)?).await
    }

    /// Connect to an initialised catalog: reads `ducklake_metadata.version`,
    /// picks the adapter (refusing unknown versions) and resolves column
    /// lists.
    pub async fn open(config: CatalogConfig) -> Result<Self> {
        let mut backend = config.open_backend().await?;
        if backend.table_columns(CatalogTable::Metadata.name()).await?.is_empty() {
            return Err(DlmError::Catalog(format!(
                "{} has no DuckLake catalog (no ducklake_metadata table); bootstrap it first",
                config.url.redacted()
            )));
        }
        let rows = backend
            .query(
                "SELECT key, value FROM {T:ducklake_metadata} WHERE scope IS NULL AND key IN ('version', 'data_path')",
                &[],
            )
            .await?;
        let mut version = None;
        let mut data_path = String::new();
        for r in rows {
            match r[0].as_str() {
                Some("version") => version = r[1].as_string(),
                Some("data_path") => data_path = r[1].as_string().unwrap_or_default(),
                _ => {}
            }
        }
        let version = version.ok_or_else(|| DlmError::Catalog("ducklake_metadata has no 'version' key".into()))?;
        let adapter = adapter_for(&version)?;
        let mut columns = HashMap::new();
        for table in CatalogTable::ALL {
            let actual = backend.table_columns(table.name()).await?;
            if actual.is_empty() {
                return Err(DlmError::Catalog(format!("catalog table {} is missing", table.name())));
            }
            columns.insert(table, resolve_columns(table, adapter.columns(table), &actual)?);
        }
        Ok(CatalogConnection {
            backend,
            config,
            adapter,
            columns,
            version,
            data_path,
        })
    }

    pub fn spec(&self) -> SpecVersion {
        self.adapter.version()
    }

    /// `ducklake_metadata.version` as stored.
    pub fn version_string(&self) -> &str {
        &self.version
    }

    /// `ducklake_metadata.data_path` as stored.
    pub fn data_path(&self) -> &str {
        &self.data_path
    }

    pub fn config(&self) -> &CatalogConfig {
        &self.config
    }

    pub fn backend_kind(&self) -> BackendKind {
        self.backend.kind()
    }

    pub fn adapter(&self) -> &dyn SpecAdapter {
        self.adapter.as_ref()
    }

    /// Direct access for tests and validators.
    pub fn backend_mut(&mut self) -> &mut dyn CatalogBackend {
        self.backend.as_mut()
    }

    pub(crate) fn writable(&self, table: CatalogTable) -> &[ColumnInfo] {
        &self.columns[&table]
    }
}

fn resolve_columns(table: CatalogTable, wanted: &[ColSpec], actual: &[ColumnInfo]) -> Result<Vec<ColumnInfo>> {
    let mut out = Vec::new();
    for spec in wanted {
        match actual.iter().find(|c| c.name.eq_ignore_ascii_case(spec.name)) {
            Some(c) => out.push(ColumnInfo {
                name: spec.name.to_string(),
                data_type: c.data_type.clone(),
            }),
            None if spec.required => {
                return Err(DlmError::Catalog(format!(
                    "catalog table {} lacks required column {}",
                    table.name(),
                    spec.name
                )));
            }
            None => {}
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_urls() {
        assert_eq!(
            CatalogUrl::parse("postgres:host=h dbname=d").unwrap(),
            CatalogUrl::Postgres {
                dsn: "host=h dbname=d".into()
            }
        );
        assert_eq!(
            CatalogUrl::parse("postgres://u:p@h/d").unwrap(),
            CatalogUrl::Postgres {
                dsn: "postgres://u:p@h/d".into()
            }
        );
        assert_eq!(
            CatalogUrl::parse("ducklake:sqlite:/tmp/x.db").unwrap(),
            CatalogUrl::Sqlite {
                path: "/tmp/x.db".into()
            }
        );
        assert!(CatalogUrl::parse("mysql:x").is_err());
    }

    #[test]
    fn never_shows_passwords() {
        let u = CatalogUrl::parse("postgres:host=h password='s3 cret' user=u").unwrap();
        assert!(!u.redacted().contains("s3"));
        assert!(!format!("{u:?}").contains("cret"));
        assert_eq!(u.secret().as_deref(), Some("s3 cret"));
        let u = CatalogUrl::parse("postgresql://user:hunter2@db:5432/x?sslmode=require").unwrap();
        assert_eq!(u.redacted(), "postgres:postgresql://user:***@db:5432/x?sslmode=require");
        assert_eq!(u.secret().as_deref(), Some("hunter2"));
        assert_eq!(scrub("failed: hunter2", Some("hunter2")), "failed: ***");
    }
}
