//! SQLite backend (rusqlite, bundled SQLite).
//!
//! Value encoding follows what DuckDB's sqlite extension stores when the
//! DuckLake extension writes through it (duckdb-sqlite
//! `SQLiteUtils::ToSQLiteType`): BOOLEAN as an INTEGER 0/1, UUID and
//! TIMESTAMPTZ as TEXT, BIGINT as INTEGER.

use super::{BackendKind, CatalogBackend, ColumnInfo, InsertOutcome, SqlRow, SqlValue, catalog_err, quote_ident};
use async_trait::async_trait;
use dlm_model::{DlmError, Result};
use rusqlite::types::{Value as SqliteValue, ValueRef};
use rusqlite::{Connection, ErrorCode};
use std::path::Path;

pub struct SqliteBackend {
    conn: Connection,
}

impl SqliteBackend {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path).map_err(|e| catalog_err("opening SQLite catalog", e))?;
        conn.busy_timeout(std::time::Duration::from_secs(30))
            .map_err(|e| catalog_err("busy_timeout", e))?;
        Ok(SqliteBackend { conn })
    }

    pub fn connection(&self) -> &Connection {
        &self.conn
    }
}

fn sqlite_err(sql: &str, e: rusqlite::Error) -> DlmError {
    let short: String = sql.chars().take(200).collect();
    DlmError::Catalog(format!("{e} in: {short}"))
}

fn to_sqlite(v: &SqlValue) -> SqliteValue {
    match v {
        SqlValue::Null => SqliteValue::Null,
        SqlValue::Int(i) => SqliteValue::Integer(*i),
        SqlValue::Bool(b) => SqliteValue::Integer(*b as i64),
        SqlValue::Text(s) => SqliteValue::Text(s.clone()),
    }
}

fn from_sqlite(v: ValueRef<'_>) -> SqlValue {
    match v {
        ValueRef::Null => SqlValue::Null,
        ValueRef::Integer(i) => SqlValue::Int(i),
        ValueRef::Real(f) => SqlValue::Text(f.to_string()),
        ValueRef::Text(t) => SqlValue::Text(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => SqlValue::Text(String::from_utf8_lossy(b).into_owned()),
    }
}

/// `$12` -> `?12` outside string literals.
fn rewrite_placeholders(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut in_str = false;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            in_str = !in_str;
            out.push(c);
        } else if c == '$' && !in_str && chars.peek().is_some_and(|d| d.is_ascii_digit()) {
            out.push('?');
        } else {
            out.push(c);
        }
    }
    out
}

impl SqliteBackend {
    fn run_query(&self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>> {
        let mut stmt = self.conn.prepare(sql).map_err(|e| sqlite_err(sql, e))?;
        let n = stmt.column_count();
        let values: Vec<SqliteValue> = params.iter().map(to_sqlite).collect();
        let mut rows = stmt
            .query(rusqlite::params_from_iter(values.iter()))
            .map_err(|e| sqlite_err(sql, e))?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(|e| sqlite_err(sql, e))? {
            let mut r = Vec::with_capacity(n);
            for i in 0..n {
                r.push(from_sqlite(row.get_ref(i).map_err(|e| sqlite_err(sql, e))?));
            }
            out.push(r);
        }
        Ok(out)
    }

    fn run_execute(&self, sql: &str, params: &[SqlValue]) -> rusqlite::Result<usize> {
        let values: Vec<SqliteValue> = params.iter().map(to_sqlite).collect();
        let mut stmt = self.conn.prepare_cached(sql)?;
        stmt.execute(rusqlite::params_from_iter(values.iter()))
    }
}

#[async_trait]
impl CatalogBackend for SqliteBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Sqlite
    }

    fn table(&self, name: &str) -> String {
        quote_ident(name)
    }

    fn rewrite_placeholders(&self, sql: String) -> String {
        rewrite_placeholders(&sql)
    }

    async fn begin(&mut self) -> Result<()> {
        // IMMEDIATE takes the write lock now, so the snapshot id read inside
        // the transaction cannot be taken by another writer before commit.
        self.conn
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(|e| sqlite_err("BEGIN IMMEDIATE", e))
    }
    async fn commit(&mut self) -> Result<()> {
        self.conn.execute_batch("COMMIT").map_err(|e| sqlite_err("COMMIT", e))
    }
    async fn rollback(&mut self) -> Result<()> {
        self.conn
            .execute_batch("ROLLBACK")
            .map_err(|e| sqlite_err("ROLLBACK", e))
    }
    async fn lock_for_commit(&mut self) -> Result<()> {
        Ok(())
    }

    async fn query(&mut self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>> {
        let sql = self.render(sql);
        self.run_query(&sql, params)
    }

    async fn execute(&mut self, sql: &str, params: &[SqlValue]) -> Result<u64> {
        let sql = self.render(sql);
        self.run_execute(&sql, params)
            .map(|n| n as u64)
            .map_err(|e| sqlite_err(&sql, e))
    }

    async fn execute_batch(&mut self, sql: &str) -> Result<()> {
        let sql = self.render(sql);
        self.conn.execute_batch(&sql).map_err(|e| sqlite_err(&sql, e))
    }

    async fn try_insert(&mut self, sql: &str, params: &[SqlValue]) -> Result<InsertOutcome> {
        let sql = self.render(sql);
        match self.run_execute(&sql, params) {
            Ok(_) => Ok(InsertOutcome::Inserted),
            Err(rusqlite::Error::SqliteFailure(f, _)) if f.code == ErrorCode::ConstraintViolation => {
                Ok(InsertOutcome::UniqueViolation)
            }
            Err(e) => Err(sqlite_err(&sql, e)),
        }
    }

    async fn table_columns(&mut self, table: &str) -> Result<Vec<ColumnInfo>> {
        let sql = format!("PRAGMA table_info({})", quote_ident(table));
        let rows = self.run_query(&sql, &[])?;
        Ok(rows
            .into_iter()
            .map(|r| ColumnInfo {
                name: r[1].as_string().unwrap_or_default(),
                data_type: r[2].as_string().unwrap_or_default().to_ascii_lowercase(),
            })
            .collect())
    }

    async fn index_columns(&mut self, table: &str) -> Result<Vec<Vec<String>>> {
        let list = self.run_query(&format!("PRAGMA index_list({})", quote_ident(table)), &[])?;
        let mut out = Vec::new();
        for idx in list {
            let name = idx[1].as_string().unwrap_or_default();
            let cols = self.run_query(&format!("PRAGMA index_info({})", quote_ident(&name)), &[])?;
            out.push(cols.into_iter().filter_map(|c| c[2].as_string()).collect());
        }
        Ok(out)
    }

    async fn insert_rows(&mut self, table: &str, columns: &[ColumnInfo], rows: &[SqlRow], _bulk: bool) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let col_list = columns
            .iter()
            .map(|c| quote_ident(&c.name))
            .collect::<Vec<_>>()
            .join(", ");
        let placeholders = (1..=columns.len())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("INSERT INTO {} ({col_list}) VALUES ({placeholders})", self.table(table));
        let mut stmt = self.conn.prepare_cached(&sql).map_err(|e| sqlite_err(&sql, e))?;
        for row in rows {
            let values: Vec<SqliteValue> = row.iter().map(to_sqlite).collect();
            stmt.execute(rusqlite::params_from_iter(values.iter()))
                .map_err(|e| sqlite_err(&sql, e))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholders_outside_strings_only() {
        assert_eq!(
            rewrite_placeholders("SELECT $1, '$2' WHERE a = $10"),
            "SELECT ?1, '$2' WHERE a = ?10"
        );
    }
}
