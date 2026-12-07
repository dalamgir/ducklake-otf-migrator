//! Driving the DuckDB CLI as a subprocess: SQL on stdin, JSON on stdout.
//!
//! Each call is a fresh in-memory DuckDB, so nothing leaks between the
//! DuckLake side and the source side except the binary and its settings
//! (both sides render values with the same binary, time zone and locale,
//! which is what makes their VARCHAR renderings comparable).

use dlm_model::{DlmError, Result};
use serde_json::Value;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

/// Environment variable naming the DuckDB CLI binary.
pub const DUCKDB_BIN_ENV: &str = "DLM_DUCKDB_BIN";

#[derive(Debug, Clone)]
pub struct DuckDbCli {
    pub bin: PathBuf,
    /// Per invocation; the process is killed when it expires.
    pub timeout: Duration,
    /// Extra CLI arguments (e.g. `-unsigned` for locally built extensions).
    pub extra_args: Vec<String>,
}

pub type JsonRow = serde_json::Map<String, Value>;

impl DuckDbCli {
    pub fn new(bin: impl Into<PathBuf>) -> Self {
        DuckDbCli {
            bin: bin.into(),
            timeout: Duration::from_secs(3600),
            extra_args: vec![],
        }
    }

    /// `DLM_DUCKDB_BIN`, when set and non-empty.
    pub fn from_env() -> Option<Self> {
        std::env::var(DUCKDB_BIN_ENV)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(DuckDbCli::new)
    }

    /// Run `sql` and return stdout. Fails on a non-zero exit (the CLI runs
    /// with `-bail`, so the first error stops it) with stderr in the message.
    pub async fn run(&self, sql: &str) -> Result<String> {
        let mut cmd = tokio::process::Command::new(&self.bin);
        // With AI_AGENT set the CLI switches to agent mode (markdown tables,
        // JSON errors); keep the output `-json` asks for.
        cmd.env_remove("AI_AGENT")
            .arg("-batch")
            .arg("-bail")
            .arg("-json")
            .args(&self.extra_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut child = cmd
            .spawn()
            .map_err(|e| DlmError::Validation(format!("cannot start duckdb at {}: {e}", self.bin.display())))?;
        let mut stdin = child.stdin.take().expect("piped stdin");
        let input = sql.to_string();
        let writer = tokio::spawn(async move {
            let _ = stdin.write_all(input.as_bytes()).await;
            let _ = stdin.shutdown().await;
        });
        let out = tokio::time::timeout(self.timeout, child.wait_with_output())
            .await
            .map_err(|_| DlmError::Validation(format!("duckdb timed out after {:?}", self.timeout)))?
            .map_err(|e| DlmError::Validation(format!("duckdb: {e}")))?;
        let _ = writer.await;
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr);
        // Older CLIs exit 0 after an error in batch mode; treat an "Error:"
        // on stderr as failure too.
        if !out.status.success() || stderr.lines().any(|l| l.contains("Error:")) {
            return Err(DlmError::Validation(format!(
                "duckdb failed ({}): {}\n-- SQL --\n{}",
                out.status,
                stderr.trim(),
                truncate(sql, 4000)
            )));
        }
        Ok(stdout)
    }

    /// Run `sql` and return the rows of the last result set. Statements
    /// before it may print their own results (`CREATE SECRET` does).
    pub async fn query_json(&self, sql: &str) -> Result<Vec<JsonRow>> {
        let out = self.run(sql).await?;
        parse_last_result(&out)
    }

    /// True if `sql` runs without error (extension probes).
    pub async fn probe(&self, sql: &str) -> bool {
        self.run(sql).await.is_ok()
    }
}

/// The CLI's JSON mode prints one array per result set; take the last one.
pub fn parse_last_result(out: &str) -> Result<Vec<JsonRow>> {
    let mut last = None;
    for v in serde_json::Deserializer::from_str(out).into_iter::<Value>() {
        let v =
            v.map_err(|e| DlmError::Validation(format!("unparseable duckdb output: {e}: {}", truncate(out, 500))))?;
        last = Some(v);
    }
    match last {
        None => Ok(vec![]),
        Some(Value::Array(rows)) => rows
            .into_iter()
            .map(|r| match r {
                Value::Object(m) => Ok(m),
                other => Err(DlmError::Validation(format!("unexpected duckdb row: {other}"))),
            })
            .collect(),
        Some(other) => Err(DlmError::Validation(format!("unexpected duckdb output: {other}"))),
    }
}

/// A JSON cell as text (`None` for NULL).
pub fn cell(row: &JsonRow, key: &str) -> Option<String> {
    match row.get(key) {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(v) => Some(v.to_string()),
    }
}

fn truncate(s: &str, n: usize) -> String {
    if s.len() <= n {
        s.to_string()
    } else {
        let mut end = n;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...", &s[..end])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_last_result_set() {
        let out = "[{\"Success\":true}]\n[{\"a\":\"1\",\"b\":null},\n{\"a\":\"2\",\"b\":3}]\n";
        let rows = parse_last_result(out).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(cell(&rows[0], "a").as_deref(), Some("1"));
        assert_eq!(cell(&rows[0], "b"), None);
        assert_eq!(cell(&rows[1], "b").as_deref(), Some("3"));
        assert!(parse_last_result("").unwrap().is_empty());
        assert!(parse_last_result("[1, 2]").is_err());
    }

    /// A stand-in CLI that reports whether `AI_AGENT` reached it. The test
    /// is only meaningful when the test process has `AI_AGENT` set (agent
    /// shells do); it passes either way.
    #[tokio::test]
    async fn child_runs_without_ai_agent() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let fake = dir.path().join("duckdb");
        std::fs::write(
            &fake,
            "#!/bin/sh\ncat >/dev/null\necho \"[{\\\"agent\\\":\\\"${AI_AGENT-unset}\\\"}]\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        let rows = DuckDbCli::new(&fake).query_json("SELECT 1;").await.unwrap();
        assert_eq!(cell(&rows[0], "agent").as_deref(), Some("unset"));
    }
}
