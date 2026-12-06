//! A small read-only connector to the DuckLake catalog database, for tier 2.
//!
//! Deliberately independent of `dlm-ducklake` (the writer): the checker must
//! not share code with what it checks. Accepts the writer's URL forms:
//!
//! * `postgres:<libpq dsn or postgresql:// url>` (also `postgresql:`)
//! * `sqlite:<path>`
//! * either of the above prefixed with `ducklake:`
//! * a bare `postgresql://` / `postgres://` URL
//!
//! Every value comes back as text (`Option<String>`), which is what
//! `simple_query` gives on Postgres and is easy to coerce from SQLite.

use dlm_model::{DlmError, Result};
use std::sync::Mutex;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogUrl {
    Postgres(String),
    Sqlite(String),
}

impl CatalogUrl {
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        let s = s.strip_prefix("ducklake:").unwrap_or(s);
        if s.starts_with("postgresql://") || s.starts_with("postgres://") {
            return Ok(CatalogUrl::Postgres(s.to_string()));
        }
        if let Some(r) = s.strip_prefix("postgresql:").or_else(|| s.strip_prefix("postgres:")) {
            return Ok(CatalogUrl::Postgres(r.to_string()));
        }
        if let Some(r) = s.strip_prefix("sqlite:") {
            let r = r.strip_prefix("//").unwrap_or(r);
            return Ok(CatalogUrl::Sqlite(r.to_string()));
        }
        Err(DlmError::Config(format!(
            "catalog url '{raw}' must start with postgres: or sqlite: (optionally prefixed by ducklake:)"
        )))
    }

    /// The string DuckDB's `ATTACH 'ducklake:<...>'` expects after the prefix.
    pub fn attach_string(&self) -> String {
        match self {
            CatalogUrl::Postgres(dsn) => format!("postgres:{dsn}"),
            CatalogUrl::Sqlite(p) => format!("sqlite:{p}"),
        }
    }
}

pub type Row = Vec<Option<String>>;

pub enum Catalog {
    Postgres {
        client: tokio_postgres::Client,
        _conn: tokio::task::JoinHandle<()>,
        schema: Option<String>,
    },
    Sqlite(Mutex<rusqlite::Connection>),
}

impl std::fmt::Debug for Catalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Catalog::Postgres { schema, .. } => write!(f, "Catalog::Postgres(schema={schema:?})"),
            Catalog::Sqlite(_) => f.write_str("Catalog::Sqlite"),
        }
    }
}

fn cat_err(e: impl std::fmt::Display) -> DlmError {
    DlmError::Catalog(e.to_string())
}

impl Catalog {
    /// Connect read-only. `metadata_schema` is the Postgres schema holding
    /// the `ducklake_*` tables (DuckLake's METADATA_SCHEMA); `None` uses the
    /// connection's search_path.
    pub async fn connect(url: &str, metadata_schema: Option<&str>) -> Result<Self> {
        match CatalogUrl::parse(url)? {
            CatalogUrl::Postgres(dsn) => {
                let (client, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
                    .await
                    .map_err(cat_err)?;
                let handle = tokio::spawn(async move {
                    if let Err(e) = conn.await {
                        tracing::warn!("catalog connection: {e}");
                    }
                });
                client
                    .simple_query("SET default_transaction_read_only = on")
                    .await
                    .map_err(cat_err)?;
                Ok(Catalog::Postgres {
                    client,
                    _conn: handle,
                    schema: metadata_schema.map(str::to_string),
                })
            }
            CatalogUrl::Sqlite(path) => {
                let c = rusqlite::Connection::open_with_flags(
                    &path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
                )
                .map_err(|e| cat_err(format!("{path}: {e}")))?;
                Ok(Catalog::Sqlite(Mutex::new(c)))
            }
        }
    }

    /// Qualified name of a catalog table.
    pub fn t(&self, name: &str) -> String {
        match self {
            Catalog::Postgres { schema: Some(s), .. } => format!("{}.{}", quote_ident(s), name),
            _ => name.to_string(),
        }
    }

    pub async fn query(&self, sql: &str) -> Result<Vec<Row>> {
        match self {
            Catalog::Postgres { client, .. } => {
                let msgs = client
                    .simple_query(sql)
                    .await
                    .map_err(|e| cat_err(format!("{e}: {sql}")))?;
                Ok(msgs
                    .into_iter()
                    .filter_map(|m| match m {
                        tokio_postgres::SimpleQueryMessage::Row(r) => {
                            Some((0..r.len()).map(|i| r.get(i).map(str::to_string)).collect())
                        }
                        _ => None,
                    })
                    .collect())
            }
            Catalog::Sqlite(c) => {
                let c = c.lock().map_err(cat_err)?;
                let mut st = c.prepare(sql).map_err(|e| cat_err(format!("{e}: {sql}")))?;
                let n = st.column_count();
                let rows = st
                    .query_map([], |r| {
                        (0..n)
                            .map(|i| {
                                use rusqlite::types::ValueRef;
                                Ok(match r.get_ref(i)? {
                                    ValueRef::Null => None,
                                    ValueRef::Integer(v) => Some(v.to_string()),
                                    ValueRef::Real(v) => Some(v.to_string()),
                                    ValueRef::Text(t) => Some(String::from_utf8_lossy(t).into_owned()),
                                    ValueRef::Blob(b) => Some(String::from_utf8_lossy(b).into_owned()),
                                })
                            })
                            .collect::<rusqlite::Result<Row>>()
                    })
                    .map_err(cat_err)?
                    .collect::<rusqlite::Result<Vec<Row>>>()
                    .map_err(cat_err)?;
                Ok(rows)
            }
        }
    }

    /// Names of the `ducklake_*` tables present (optional tables such as
    /// `ducklake_column_mapping` are missing in old catalogs).
    pub async fn tables(&self) -> Result<Vec<String>> {
        let sql = match self {
            Catalog::Postgres { schema: Some(s), .. } => format!(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = {} AND table_name LIKE 'ducklake%'",
                quote_str(s)
            ),
            Catalog::Postgres { schema: None, .. } => "SELECT table_name FROM information_schema.tables \
                 WHERE table_schema = ANY (current_schemas(false)) AND table_name LIKE 'ducklake%'"
                .to_string(),
            Catalog::Sqlite(_) => {
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'ducklake%'".to_string()
            }
        };
        Ok(self
            .query(&sql)
            .await?
            .into_iter()
            .filter_map(|r| r.into_iter().next().flatten())
            .collect())
    }
}

pub fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

pub fn quote_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub fn as_i64(v: &Option<String>) -> Option<i64> {
    v.as_deref().and_then(|s| {
        s.trim()
            .parse::<i64>()
            .ok()
            .or_else(|| s.trim().parse::<f64>().ok().map(|f| f as i64))
    })
}

pub fn as_i128(v: &Option<String>) -> Option<i128> {
    v.as_deref().and_then(|s| {
        let s = s.trim();
        s.parse::<i128>()
            .ok()
            .or_else(|| s.strip_suffix(".0").and_then(|x| x.parse().ok()))
    })
}

pub fn as_bool(v: &Option<String>) -> Option<bool> {
    match v.as_deref().map(|s| s.trim().to_ascii_lowercase()) {
        Some(s) if s == "t" || s == "true" || s == "1" => Some(true),
        Some(s) if s == "f" || s == "false" || s == "0" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_url_forms() {
        assert_eq!(
            CatalogUrl::parse("ducklake:postgres:dbname=x host=h").unwrap(),
            CatalogUrl::Postgres("dbname=x host=h".into())
        );
        assert_eq!(
            CatalogUrl::parse("postgres:dbname=x").unwrap(),
            CatalogUrl::Postgres("dbname=x".into())
        );
        assert_eq!(
            CatalogUrl::parse("postgresql://u@h/db").unwrap(),
            CatalogUrl::Postgres("postgresql://u@h/db".into())
        );
        assert_eq!(
            CatalogUrl::parse("sqlite:/tmp/c.db").unwrap(),
            CatalogUrl::Sqlite("/tmp/c.db".into())
        );
        assert_eq!(
            CatalogUrl::parse("ducklake:sqlite:rel.db").unwrap(),
            CatalogUrl::Sqlite("rel.db".into())
        );
        assert!(CatalogUrl::parse("/tmp/x.ducklake").is_err());
        assert_eq!(
            CatalogUrl::parse("sqlite:/tmp/c.db").unwrap().attach_string(),
            "sqlite:/tmp/c.db"
        );
    }

    #[test]
    fn coerces_values() {
        assert_eq!(as_i64(&Some("12".into())), Some(12));
        assert_eq!(as_bool(&Some("t".into())), Some(true));
        assert_eq!(as_bool(&Some("0".into())), Some(false));
        assert_eq!(
            as_i128(&Some("170141183460469231731687303715884105727".into())),
            Some(i128::MAX)
        );
    }
}
