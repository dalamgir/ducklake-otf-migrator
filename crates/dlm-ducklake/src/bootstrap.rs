//! Creating an empty DuckLake catalog.
//!
//! Production path: [`bootstrap_with_duckdb`] lets the extension create the
//! catalog with `ATTACH 'ducklake:<backend>:...' (DATA_PATH ...)` through
//! the DuckDB CLI, so each backend gets the extension's real column types
//! (delta2ducklake learned this the hard way). [`bootstrap_with_ddl`] runs the
//! extension's own DDL copied verbatim (see [`crate::ddl`]) for tests and
//! machines without DuckDB.

use crate::backend::{BackendKind, quote_ident, quote_literal};
use crate::connection::{CatalogConfig, scrub};
use crate::ddl::create_catalog_sql;
use crate::encode::snapshot_time_text;
use crate::spec::CatalogTable;
use dlm_model::ids::{ObjectUrl, TimestampMicros};
use dlm_model::spec::SpecVersion;
use dlm_model::{DlmError, Result};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::io::AsyncWriteExt;

/// Environment variable naming the DuckDB CLI built with the DuckLake extension.
pub const DUCKDB_BIN_ENV: &str = "DLM_DUCKDB_BIN";

/// The DuckDB binary from `DLM_DUCKDB_BIN`, if set and present.
pub fn duckdb_bin_from_env() -> Option<PathBuf> {
    std::env::var_os(DUCKDB_BIN_ENV)
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty() && p.exists())
}

/// DuckLake DATA_PATH as the catalog stores it: a local path for `file://`
/// URLs, the URL otherwise, always with a trailing `/`.
pub fn normalize_data_path(data_path: &str) -> Result<String> {
    let url = if data_path.contains("://") || data_path.starts_with('/') {
        ObjectUrl::parse(data_path)?
    } else {
        return Err(DlmError::Config(format!("DATA_PATH '{data_path}' must be absolute")));
    };
    Ok(crate::apply::catalog_path(&url.as_dir()))
}

/// Run DuckDB SQL through the CLI. SQL goes in on stdin so a password in an
/// ATTACH string never appears in the process list; output is scrubbed of
/// `secret` before it is returned or put in an error.
pub async fn run_duckdb_sql(duckdb_bin: &Path, sql: &str, secret: Option<&str>) -> Result<String> {
    let mut child = tokio::process::Command::new(duckdb_bin)
        // With AI_AGENT set, recent CLIs switch to "agent mode" (markdown
        // tables, JSON errors); keep the plain output this code parses.
        .env_remove("AI_AGENT")
        .arg("-batch")
        .arg("-bail")
        .arg(":memory:")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| DlmError::Config(format!("can't run DuckDB at {}: {e}", duckdb_bin.display())))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(sql.as_bytes()).await?;
        stdin.shutdown().await?;
    }
    let out = child.wait_with_output().await?;
    let stdout = scrub(&String::from_utf8_lossy(&out.stdout), secret);
    let stderr = scrub(&String::from_utf8_lossy(&out.stderr), secret);
    if !out.status.success() || stderr.contains("Error:") {
        return Err(DlmError::Catalog(format!(
            "DuckDB failed ({}): {}{}",
            out.status,
            stderr.trim(),
            if stdout.trim().is_empty() {
                String::new()
            } else {
                format!(" / {}", stdout.trim())
            }
        )));
    }
    Ok(stdout)
}

/// The ATTACH statement for a catalog. Contains credentials: never log it.
pub fn attach_sql(catalog: &CatalogConfig, alias: &str, data_path: Option<&str>, spec: Option<SpecVersion>) -> String {
    let mut opts = Vec::new();
    if let Some(dp) = data_path {
        opts.push(format!("DATA_PATH {}", quote_literal(dp)));
    }
    if let Some(schema) = &catalog.metadata_schema {
        opts.push(format!("METADATA_SCHEMA {}", quote_literal(schema)));
    }
    if let Some(spec) = spec {
        // ducklake_storage.cpp: ATTACH option DUCKLAKE_VERSION ('1.0' or '1.1').
        opts.push(format!("DUCKLAKE_VERSION {}", quote_literal(spec.as_str())));
    }
    let opts = if opts.is_empty() {
        String::new()
    } else {
        format!(" ({})", opts.join(", "))
    };
    format!(
        "ATTACH {} AS {}{opts};",
        quote_literal(&catalog.url.attach_string()),
        quote_ident(alias)
    )
}

/// Create the catalog through the real extension (production path).
pub async fn bootstrap_with_duckdb(
    duckdb_bin: &Path,
    catalog: &CatalogConfig,
    data_path: &str,
    spec: SpecVersion,
) -> Result<()> {
    let data_path = normalize_data_path(data_path)?;
    let sql = format!(
        "{}\nSELECT count(*) FROM ducklake_snapshots('lake');\nDETACH lake;\n",
        attach_sql(catalog, "lake", Some(&data_path), Some(spec))
    );
    run_duckdb_sql(duckdb_bin, &sql, catalog.url.secret().as_deref()).await?;
    Ok(())
}

/// Create the catalog with the extension's DDL and initial rows, without
/// DuckDB. If a catalog already exists at the same spec this is a no-op.
pub async fn bootstrap_with_ddl(catalog: &CatalogConfig, data_path: &str, spec: SpecVersion) -> Result<()> {
    let data_path = normalize_data_path(data_path)?;
    let mut backend = catalog.open_backend().await?;
    if !backend.table_columns(CatalogTable::Metadata.name()).await?.is_empty() {
        let rows = backend
            .query(
                "SELECT value FROM {T:ducklake_metadata} WHERE key = 'version' AND scope IS NULL",
                &[],
            )
            .await?;
        let existing = rows.first().and_then(|r| r[0].as_string()).unwrap_or_default();
        if existing == spec.as_str() {
            return Ok(());
        }
        return Err(DlmError::Catalog(format!(
            "{} already holds a DuckLake catalog at spec '{existing}'",
            catalog.url.redacted()
        )));
    }
    let prefix = match backend.kind() {
        BackendKind::Postgres => {
            let qualified = backend.table("x");
            qualified[..qualified.len() - "\"x\"".len()].to_string()
        }
        BackendKind::Sqlite => String::new(),
    };
    let mut sql = String::new();
    if backend.kind() == BackendKind::Postgres
        && let Some(schema) = &catalog.metadata_schema
    {
        sql.push_str(&format!("CREATE SCHEMA IF NOT EXISTS {};\n", quote_ident(schema)));
    }
    sql.push_str(&create_catalog_sql(
        backend.kind(),
        &prefix,
        spec,
        &data_path,
        &snapshot_time_text(TimestampMicros::now().0),
        &uuid::Uuid::new_v4().to_string(),
    ));
    backend.begin().await?;
    if let Err(e) = backend.execute_batch(&sql).await {
        let _ = backend.rollback().await;
        return Err(e);
    }
    backend.commit().await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stand-in CLI that reports whether `AI_AGENT` reached it
    /// (meaningful when the test process has it set, as agent shells do).
    #[tokio::test]
    async fn child_runs_without_ai_agent() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let fake = dir.path().join("duckdb");
        std::fs::write(&fake, "#!/bin/sh\ncat >/dev/null\necho \"agent=${AI_AGENT-unset}\"\n").unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        let out = run_duckdb_sql(&fake, "SELECT 1;", None).await.unwrap();
        assert_eq!(out.trim(), "agent=unset");
    }
}
