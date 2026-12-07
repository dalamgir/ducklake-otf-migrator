//! Postgres backend (tokio-postgres).
//!
//! Bulk rows go through binary COPY into a session temp table created
//! `LIKE` the catalog table, then `INSERT ... SELECT` in the same
//! transaction (design doc "Commit protocol", bulk path). Temp tables are
//! session objects of the migrator's own connection: no catalog table is
//! ever created or dropped (M0: drops leak stats rows).

use super::tls::{SslMode, split_tls_params};
use super::{BackendKind, CatalogBackend, ColumnInfo, InsertOutcome, SqlRow, SqlValue, catalog_err, quote_ident};
use async_trait::async_trait;
use dlm_model::{DlmError, Result};
use futures_util::pin_mut;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;

/// Advisory lock key that serialises migrator commits on one catalog
/// database: the first 8 bytes of "dlm-lake" as a big-endian i64.
pub const ADVISORY_LOCK_KEY: i64 = 0x646c_6d2d_6c61_6b65;

/// Postgres allows 65535 bind parameters per statement.
const MAX_PARAMS: usize = 60_000;

pub struct PostgresBackend {
    client: Client,
    schema: String,
    _conn: tokio::task::JoinHandle<()>,
}

impl PostgresBackend {
    /// Connect with a libpq DSN or `postgres://` URL. `metadata_schema`
    /// defaults to the connection's `current_schema()`. TLS follows the
    /// DSN's `sslmode` (default `prefer`) and `sslrootcert`, as libpq does
    /// (see [`super::tls`]).
    pub async fn connect(dsn: &str, metadata_schema: Option<&str>) -> Result<Self> {
        let (rest, tls) = split_tls_params(dsn)?;
        let mut config: tokio_postgres::Config = rest
            .parse()
            // tokio-postgres errors never echo the password.
            .map_err(|e| catalog_err("parsing the Postgres DSN", e))?;
        config.ssl_mode(tls.tokio_mode());
        let (client, handle) = if tls.mode == SslMode::Disable {
            let (client, connection) = config
                .connect(NoTls)
                .await
                .map_err(|e| catalog_err("connecting to Postgres", e))?;
            (client, tokio::spawn(drive(connection)))
        } else {
            let connector = MakeRustlsConnect::new(tls.client_config()?);
            let (client, connection) = config
                .connect(connector)
                .await
                .map_err(|e| catalog_err(&format!("connecting to Postgres (sslmode={:?})", tls.mode), e))?;
            (client, tokio::spawn(drive(connection)))
        };
        client
            .batch_execute("SET TIME ZONE 'UTC'")
            .await
            .map_err(|e| catalog_err("SET TIME ZONE", e))?;
        let schema = match metadata_schema {
            Some(s) => s.to_string(),
            None => {
                let row = client
                    .query_one("SELECT current_schema()::text", &[])
                    .await
                    .map_err(|e| catalog_err("current_schema()", e))?;
                row.get::<_, Option<String>>(0).unwrap_or_else(|| "public".to_string())
            }
        };
        Ok(PostgresBackend {
            client,
            schema,
            _conn: handle,
        })
    }

    pub fn schema(&self) -> &str {
        &self.schema
    }
}

async fn drive<S, T>(connection: tokio_postgres::Connection<S, T>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    if let Err(e) = connection.await {
        tracing::warn!("postgres catalog connection closed: {e}");
    }
}

fn pg_err(sql: &str, e: tokio_postgres::Error) -> DlmError {
    let short: String = sql.chars().take(200).collect();
    match e.as_db_error() {
        Some(db) => DlmError::Catalog(format!("{} ({}) in: {short}", db.message(), db.code().code())),
        None => DlmError::Catalog(format!("{e} in: {short}")),
    }
}

fn to_params(params: &[SqlValue]) -> Vec<Box<dyn ToSql + Sync + Send>> {
    params
        .iter()
        .map(|p| -> Box<dyn ToSql + Sync + Send> {
            match p {
                SqlValue::Null => Box::new(Option::<String>::None),
                SqlValue::Int(v) => Box::new(*v),
                SqlValue::Bool(v) => Box::new(*v),
                SqlValue::Text(v) => Box::new(v.clone()),
            }
        })
        .collect()
}

fn decode_row(row: &tokio_postgres::Row) -> Result<SqlRow> {
    let mut out = Vec::with_capacity(row.len());
    for (i, col) in row.columns().iter().enumerate() {
        let ty = col.type_();
        let v = if *ty == Type::INT8 {
            SqlValue::opt_int(row.get::<_, Option<i64>>(i))
        } else if *ty == Type::INT4 {
            SqlValue::opt_int(row.get::<_, Option<i32>>(i).map(i64::from))
        } else if *ty == Type::INT2 {
            SqlValue::opt_int(row.get::<_, Option<i16>>(i).map(i64::from))
        } else if *ty == Type::BOOL {
            SqlValue::opt_bool(row.get::<_, Option<bool>>(i))
        } else if *ty == Type::TEXT || *ty == Type::VARCHAR || *ty == Type::NAME || *ty == Type::BPCHAR {
            SqlValue::opt_text(row.get::<_, Option<String>>(i))
        } else {
            return Err(DlmError::Catalog(format!(
                "column {} has Postgres type {ty}; cast it to text in the query",
                col.name()
            )));
        };
        out.push(v);
    }
    Ok(out)
}

fn copy_type(data_type: &str) -> Option<Type> {
    match data_type {
        "bigint" => Some(Type::INT8),
        "integer" => Some(Type::INT4),
        "boolean" => Some(Type::BOOL),
        "character varying" => Some(Type::VARCHAR),
        "text" => Some(Type::TEXT),
        _ => None,
    }
}

#[async_trait]
impl CatalogBackend for PostgresBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::Postgres
    }

    fn table(&self, name: &str) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(name))
    }

    async fn begin(&mut self) -> Result<()> {
        self.client.batch_execute("BEGIN").await.map_err(|e| pg_err("BEGIN", e))
    }
    async fn commit(&mut self) -> Result<()> {
        self.client
            .batch_execute("COMMIT")
            .await
            .map_err(|e| pg_err("COMMIT", e))
    }
    async fn rollback(&mut self) -> Result<()> {
        self.client
            .batch_execute("ROLLBACK")
            .await
            .map_err(|e| pg_err("ROLLBACK", e))
    }

    async fn lock_for_commit(&mut self) -> Result<()> {
        // Concurrent migrator workers serialise here instead of racing and
        // paying a full stats read per retry (M0 RESULTS.md).
        self.client
            .execute("SELECT pg_advisory_xact_lock($1)", &[&ADVISORY_LOCK_KEY])
            .await
            .map(|_| ())
            .map_err(|e| pg_err("pg_advisory_xact_lock", e))
    }

    async fn query(&mut self, sql: &str, params: &[SqlValue]) -> Result<Vec<SqlRow>> {
        let sql = self.render(sql);
        let boxed = to_params(params);
        let refs: Vec<&(dyn ToSql + Sync)> = boxed.iter().map(|b| b.as_ref() as &(dyn ToSql + Sync)).collect();
        let rows = self.client.query(&sql, &refs).await.map_err(|e| pg_err(&sql, e))?;
        rows.iter().map(decode_row).collect()
    }

    async fn execute(&mut self, sql: &str, params: &[SqlValue]) -> Result<u64> {
        let sql = self.render(sql);
        let boxed = to_params(params);
        let refs: Vec<&(dyn ToSql + Sync)> = boxed.iter().map(|b| b.as_ref() as &(dyn ToSql + Sync)).collect();
        self.client.execute(&sql, &refs).await.map_err(|e| pg_err(&sql, e))
    }

    async fn execute_batch(&mut self, sql: &str) -> Result<()> {
        let sql = self.render(sql);
        self.client.batch_execute(&sql).await.map_err(|e| pg_err(&sql, e))
    }

    async fn try_insert(&mut self, sql: &str, params: &[SqlValue]) -> Result<InsertOutcome> {
        let sql = self.render(sql);
        let boxed = to_params(params);
        let refs: Vec<&(dyn ToSql + Sync)> = boxed.iter().map(|b| b.as_ref() as &(dyn ToSql + Sync)).collect();
        match self.client.execute(&sql, &refs).await {
            Ok(_) => Ok(InsertOutcome::Inserted),
            Err(e) if e.code() == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION) => {
                Ok(InsertOutcome::UniqueViolation)
            }
            Err(e) => Err(pg_err(&sql, e)),
        }
    }

    async fn table_columns(&mut self, table: &str) -> Result<Vec<ColumnInfo>> {
        let rows = self
            .client
            .query(
                "SELECT column_name::text, data_type::text FROM information_schema.columns \
                 WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
                &[&self.schema, &table],
            )
            .await
            .map_err(|e| pg_err("information_schema.columns", e))?;
        Ok(rows
            .iter()
            .map(|r| ColumnInfo {
                name: r.get(0),
                data_type: r.get::<_, String>(1).to_ascii_lowercase(),
            })
            .collect())
    }

    async fn index_columns(&mut self, table: &str) -> Result<Vec<Vec<String>>> {
        let rows = self
            .client
            .query(
                "SELECT i.indexrelid::bigint, a.attname::text \
                 FROM pg_index i \
                 JOIN pg_class c ON c.oid = i.indrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true \
                 JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum \
                 WHERE n.nspname = $1 AND c.relname = $2 \
                 ORDER BY i.indexrelid, k.ord",
                &[&self.schema, &table],
            )
            .await
            .map_err(|e| pg_err("pg_index", e))?;
        let mut out: Vec<(i64, Vec<String>)> = Vec::new();
        for r in rows {
            let id: i64 = r.get(0);
            let col: String = r.get(1);
            match out.last_mut() {
                Some((last, cols)) if *last == id => cols.push(col),
                _ => out.push((id, vec![col])),
            }
        }
        Ok(out.into_iter().map(|(_, c)| c).collect())
    }

    async fn insert_rows(&mut self, table: &str, columns: &[ColumnInfo], rows: &[SqlRow], bulk: bool) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let types: Option<Vec<Type>> = columns.iter().map(|c| copy_type(&c.data_type)).collect();
        if bulk && let Some(types) = types {
            return self.copy_rows(table, columns, &types, rows).await;
        }
        // Multi-row INSERT with text parameters cast to the declared type.
        let col_list = columns
            .iter()
            .map(|c| quote_ident(&c.name))
            .collect::<Vec<_>>()
            .join(", ");
        let per_chunk = (MAX_PARAMS / columns.len().max(1)).max(1);
        for chunk in rows.chunks(per_chunk) {
            let mut sql = format!("INSERT INTO {} ({col_list}) VALUES ", self.table(table));
            let mut params: Vec<Option<String>> = Vec::with_capacity(chunk.len() * columns.len());
            for (ri, row) in chunk.iter().enumerate() {
                if ri > 0 {
                    sql.push_str(", ");
                }
                sql.push('(');
                for (ci, col) in columns.iter().enumerate() {
                    if ci > 0 {
                        sql.push_str(", ");
                    }
                    params.push(row[ci].as_string());
                    sql.push_str(&format!("CAST(${}::text AS {})", params.len(), col.data_type));
                }
                sql.push(')');
            }
            let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
            self.client.execute(&sql, &refs).await.map_err(|e| pg_err(&sql, e))?;
        }
        Ok(())
    }
}

impl PostgresBackend {
    async fn copy_rows(&mut self, table: &str, columns: &[ColumnInfo], types: &[Type], rows: &[SqlRow]) -> Result<()> {
        let stage = format!("dlm_stage_{table}");
        // Always issued (cheap): a rolled-back transaction also rolls back
        // the temp table's creation.
        let sql = format!(
            "CREATE TEMP TABLE IF NOT EXISTS {} (LIKE {})",
            quote_ident(&stage),
            self.table(table)
        );
        self.client.batch_execute(&sql).await.map_err(|e| pg_err(&sql, e))?;
        let col_list = columns
            .iter()
            .map(|c| quote_ident(&c.name))
            .collect::<Vec<_>>()
            .join(", ");
        let copy_sql = format!("COPY {} ({col_list}) FROM STDIN BINARY", quote_ident(&stage));
        let sink = self
            .client
            .copy_in(copy_sql.as_str())
            .await
            .map_err(|e| pg_err(&copy_sql, e))?;
        let writer = BinaryCopyInWriter::new(sink, types);
        pin_mut!(writer);
        for row in rows {
            let mut vals: Vec<Box<dyn ToSql + Sync + Send>> = Vec::with_capacity(row.len());
            for (v, ty) in row.iter().zip(types) {
                let b: Box<dyn ToSql + Sync + Send> = if *ty == Type::INT8 {
                    Box::new(v.as_i64())
                } else if *ty == Type::INT4 {
                    Box::new(v.as_i64().map(|x| x as i32))
                } else if *ty == Type::BOOL {
                    Box::new(v.as_bool())
                } else {
                    Box::new(v.as_string())
                };
                vals.push(b);
            }
            let refs: Vec<&(dyn ToSql + Sync)> = vals.iter().map(|b| b.as_ref() as &(dyn ToSql + Sync)).collect();
            writer.as_mut().write(&refs).await.map_err(|e| pg_err(&copy_sql, e))?;
        }
        writer.finish().await.map_err(|e| pg_err(&copy_sql, e))?;
        let sql = format!(
            "INSERT INTO {} ({col_list}) SELECT {col_list} FROM {}; DELETE FROM {};",
            self.table(table),
            quote_ident(&stage),
            quote_ident(&stage)
        );
        self.client.batch_execute(&sql).await.map_err(|e| pg_err(&sql, e))
    }
}
