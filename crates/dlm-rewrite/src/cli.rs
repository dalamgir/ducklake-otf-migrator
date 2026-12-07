//! The DuckDB CLI as a subprocess: SQL on stdin, `-bail` so the first error
//! stops the script (an open transaction then rolls back), `-json` output.
//!
//! The CLI switches to an "agent" output mode when `AI_AGENT` or
//! `CLAUDECODE` is set; both are removed from the child's environment so
//! output is plain JSON regardless of who runs the migrator.

use dlm_model::{DlmError, Result};
use serde_json::Value;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

pub type JsonRow = serde_json::Map<String, Value>;

#[derive(Debug, Clone)]
pub struct DuckDb {
    pub bin: PathBuf,
    pub timeout: Duration,
    pub extra_args: Vec<String>,
}

impl DuckDb {
    pub fn new(bin: impl Into<PathBuf>) -> Self {
        DuckDb {
            bin: bin.into(),
            timeout: Duration::from_secs(6 * 3600),
            extra_args: vec![],
        }
    }

    /// Run a script; stdout on success, an error with stderr and the SQL
    /// (truncated) otherwise.
    pub async fn run(&self, sql: &str) -> Result<String> {
        let mut cmd = tokio::process::Command::new(&self.bin);
        cmd.arg("-batch")
            .arg("-bail")
            .arg("-json")
            .args(&self.extra_args)
            .env_remove("AI_AGENT")
            .env_remove("CLAUDECODE")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd
            .spawn()
            .map_err(|e| DlmError::Config(format!("cannot start duckdb at {}: {e}", self.bin.display())))?;
        let mut stdin = child.stdin.take().expect("piped stdin");
        let input = sql.to_string();
        let writer = tokio::spawn(async move {
            let _ = stdin.write_all(input.as_bytes()).await;
            let _ = stdin.shutdown().await;
        });
        let out = tokio::time::timeout(self.timeout, child.wait_with_output())
            .await
            .map_err(|_| DlmError::Other(format!("duckdb timed out after {:?}", self.timeout)))?
            .map_err(|e| DlmError::Other(format!("duckdb: {e}")))?;
        let _ = writer.await;
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr);
        if !out.status.success() || stderr.lines().any(|l| l.contains("Error:")) {
            return Err(DlmError::Other(format!(
                "duckdb failed ({}): {}\n-- SQL --\n{}",
                out.status,
                stderr.trim(),
                truncate(sql, 4000)
            )));
        }
        Ok(stdout)
    }

    /// Rows of the last result set.
    pub async fn query(&self, sql: &str) -> Result<Vec<JsonRow>> {
        let out = self.run(sql).await?;
        last_result(&out)
    }
}

fn truncate(s: &str, n: usize) -> String {
    if s.len() <= n {
        return s.to_string();
    }
    let mut end = n;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}... ({} bytes)", &s[..end], s.len())
}

/// The CLI prints one JSON array per result set; take the last one.
pub fn last_result(out: &str) -> Result<Vec<JsonRow>> {
    let mut last = None;
    for v in serde_json::Deserializer::from_str(out).into_iter::<Value>() {
        let v = v.map_err(|e| DlmError::Other(format!("cannot parse duckdb JSON output: {e}")))?;
        if let Value::Array(a) = v {
            last = Some(a);
        }
    }
    Ok(last
        .unwrap_or_default()
        .into_iter()
        .filter_map(|v| match v {
            Value::Object(m) => Some(m),
            _ => None,
        })
        .collect())
}

/// A cell as text (numbers and booleans rendered, NULL as None).
pub fn cell(row: &JsonRow, key: &str) -> Option<String> {
    match row.get(key)? {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

pub fn cell_bool(row: &JsonRow, key: &str) -> bool {
    match row.get(key) {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s.eq_ignore_ascii_case("true"),
        _ => false,
    }
}

pub fn cell_u64(row: &JsonRow, key: &str) -> Option<u64> {
    cell(row, key).and_then(|s| s.parse().ok())
}
