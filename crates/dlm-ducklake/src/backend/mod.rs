//! Catalog database backends.
//!
//! The writer talks to the catalog database through [`CatalogBackend`], a
//! small async trait with one implementation per database: Postgres
//! (tokio-postgres, binary COPY for bulk rows) and SQLite (rusqlite,
//! prepared statements). A DuckDB-file backend can be added later behind the
//! same trait.
//!
//! SQL handed to a backend uses Postgres-style `$1` placeholders and
//! unqualified `ducklake_*` table names wrapped as `{T:name}`; each backend
//! rewrites both for its dialect (see [`CatalogBackend::render`]).

pub mod postgres;
pub mod sqlite;
pub mod tls;

use async_trait::async_trait;
use dlm_model::{DlmError, Result};

/// A parameter or result value. The catalog only stores BIGINT, VARCHAR,
/// BOOLEAN, UUID and TIMESTAMPTZ columns; UUIDs and timestamps travel as text
/// and are cast to the column type by the backend.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Int(i64),
    Bool(bool),
    Text(String),
}

impl SqlValue {
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            SqlValue::Int(v) => Some(*v),
            SqlValue::Bool(b) => Some(*b as i64),
            SqlValue::Text(s) => s.trim().parse().ok(),
            SqlValue::Null => None,
        }
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            SqlValue::Text(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_string(&self) -> Option<String> {
        match self {
            SqlValue::Text(s) => Some(s.clone()),
            SqlValue::Int(v) => Some(v.to_string()),
            SqlValue::Bool(b) => Some(b.to_string()),
            SqlValue::Null => None,
        }
    }
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            SqlValue::Bool(b) => Some(*b),
            SqlValue::Int(v) => Some(*v != 0),
            SqlValue::Text(s) => match s.to_ascii_lowercase().as_str() {
                "true" | "t" | "1" => Some(true),
                "false" | "f" | "0" => Some(false),
                _ => None,
            },
            SqlValue::Null => None,
        }
    }
    pub fn is_null(&self) -> bool {
        matches!(self, SqlValue::Null)
    }
    pub fn opt_int(v: Option<i64>) -> SqlValue {
        v.map(SqlValue::Int).unwrap_or(SqlValue::Null)
    }
    pub fn opt_text(v: Option<String>) -> SqlValue {
        v.map(SqlValue::Text).unwrap_or(SqlValue::Null)
    }
    pub fn opt_bool(v: Option<bool>) -> SqlValue {
        v.map(SqlValue::Bool).unwrap_or(SqlValue::Null)
    }
}

pub type SqlRow = Vec<SqlValue>;

/// A column of a catalog table as the live database declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnInfo {
    pub name: String,
    /// Declared type, lower case (`bigint`, `character varying`, `varchar`, ...).
    pub data_type: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendKind {
    Postgres,
    Sqlite,
}

impl BackendKind {
    /// The `ducklake:<kind>:` prefix of an ATTACH string.
    pub fn attach_prefix(self) -> &'static str {
        match self {
            BackendKind::Postgres => "postgres",
            BackendKind::Sqlite => "sqlite",
        }
    }
}

/// Outcome of a statement that may hit a primary-key conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertOutcome {
    Inserted,
    UniqueViolation,
}

#[async_trait]
pub trait CatalogBackend: Send {
    fn kind(&self) -> BackendKind;

    /// The qualified name of a catalog table (`"schema".ducklake_x` on
    /// Postgres, `ducklake_x` on SQLite).
    fn table(&self, name: &str) -> String;

    /// Rewrite `{T:name}` table references and `$n` placeholders for this
    /// backend.
    fn render(&self, sql: &str) -> String {
        let mut out = String::with_capacity(sql.len() + 16);
        let mut rest = sql;
        while let Some(pos) = rest.find("{T:") {
            out.push_str(&rest[..pos]);
            let after = &rest[pos + 3..];
            let end = after.find('}').unwrap_or(after.len());
            out.push_str(&self.table(&after[..end]));
            rest = after.get(end + 1..).unwrap_or("");
        }
        out.push_str(rest);
        self.rewrite_placeholders(out)
    }

    fn rewrite_placeholders(&self, sql: String) -> String {
        sql
    }

    async fn begin(&mut self) -> Result<()>;
    async fn commit(&mut self) -> Result<()>;
    async fn rollback(&mut self) -> Result<()>;

    /// Serialise migrator commits on this catalog (Postgres:
    /// `pg_advisory_xact_lock`; SQLite: the write lock taken by `BEGIN
    /// IMMEDIATE`). Called right after [`begin`](Self::begin).
    async fn lock_for_commit(&mut self) -> Result<()>;

    async fn query(&mut self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>>;
    async fn execute(&mut self, sql: &str, params: &[SqlValue]) -> Result<u64>;
    /// Several statements without parameters.
    async fn execute_batch(&mut self, sql: &str) -> Result<()>;

    /// Execute an INSERT that may fail on a unique/primary key.
    async fn try_insert(&mut self, sql: &str, params: &[SqlValue]) -> Result<InsertOutcome>;

    /// Columns of a catalog table in declaration order; empty if the table
    /// does not exist.
    async fn table_columns(&mut self, table: &str) -> Result<Vec<ColumnInfo>>;

    /// Indexes on a catalog table, as their column lists.
    async fn index_columns(&mut self, table: &str) -> Result<Vec<Vec<String>>>;

    /// Insert rows into a catalog table. `columns` are the target columns
    /// (types as declared). `bulk` asks for the bulk path (binary COPY via a
    /// session temp table on Postgres); backends without one ignore it.
    async fn insert_rows(&mut self, table: &str, columns: &[ColumnInfo], rows: &[SqlRow], bulk: bool) -> Result<()>;
}

pub(crate) fn catalog_err(context: &str, e: impl std::fmt::Display) -> DlmError {
    DlmError::Catalog(format!("{context}: {e}"))
}

/// Quote an SQL identifier with double quotes.
pub fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// Quote an SQL string literal.
pub fn quote_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}
