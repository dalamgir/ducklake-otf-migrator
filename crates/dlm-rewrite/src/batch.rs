//! Batching: which rows go into which transaction.
//!
//! Each batch is one DuckLake snapshot and one database transaction, so a
//! crash loses at most the batch in flight (the CLI runs with `-bail`, so an
//! error stops before `COMMIT` and the transaction rolls back). Batch keys
//! are deterministic functions of the source and the limits, so a resumed
//! run recomputes the same keys and skips the ones already committed.

use crate::source::SourceFile;
use crate::sql::{SRC, quote_ident, sql_str};
use dlm_model::value::Value;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchLimits {
    /// Most source files per batch. Partitions are never split unless one
    /// partition alone exceeds this.
    pub max_files_per_batch: usize,
    /// Most source bytes per batch (when sizes are known).
    pub max_bytes_per_batch: u64,
}

impl Default for BatchLimits {
    fn default() -> Self {
        BatchLimits {
            max_files_per_batch: 1000,
            max_bytes_per_batch: 8 << 30,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum BatchScope {
    /// Exactly these source files (file-list sources).
    Files(Vec<SourceFile>),
    /// Rows of the relation matching a predicate over `__s` (relation sources).
    Filter { predicate: String },
    /// The whole relation.
    All,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Batch {
    /// Stable id, recorded in commit_extra_info and the progress store.
    pub key: String,
    pub index: usize,
    pub of: usize,
    /// Human-readable partition label(s).
    pub label: String,
    pub scope: BatchScope,
}

/// `a=1/b=x` for a file's partition tuple; `<unpartitioned>` when empty.
pub fn partition_label(values: &[(String, Value)]) -> String {
    if values.is_empty() {
        return "<unpartitioned>".into();
    }
    values
        .iter()
        .map(|(k, v)| format!("{k}={}", value_label(v)))
        .collect::<Vec<_>>()
        .join("/")
}

fn value_label(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::String(s) => s.clone(),
        Value::Int(i) => i.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Date(d) => iso_date(*d),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

/// Days since 1970-01-01 as `YYYY-MM-DD` (Hinnant's civil_from_days).
fn iso_date(days: i32) -> String {
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    format!("{y:04}-{m:02}-{d:02}")
}

/// FNV-1a 64, hex: short stable keys.
pub fn stable_hash(parts: &[&str]) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for p in parts {
        for b in p.as_bytes().iter().chain(std::iter::once(&0u8)) {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
    }
    format!("{h:016x}")
}

/// Batches for a file-list source: files grouped by partition (sorted by
/// label, files sorted by path), consecutive partitions coalesced up to the
/// limits, a partition larger than the limits split into chunks. The key
/// hashes the batch's file paths.
pub fn file_batches(files: &[SourceFile], limits: &BatchLimits) -> Vec<Batch> {
    let mut groups: BTreeMap<String, Vec<SourceFile>> = BTreeMap::new();
    for f in files {
        groups.entry(partition_label(&f.partition)).or_default().push(f.clone());
    }
    let max_files = limits.max_files_per_batch.max(1);
    let max_bytes = limits.max_bytes_per_batch.max(1);
    let mut pending: Vec<(Vec<String>, Vec<SourceFile>)> = vec![];
    let mut cur_labels: Vec<String> = vec![];
    let mut cur: Vec<SourceFile> = vec![];
    let mut cur_bytes = 0u64;
    let flush = |labels: &mut Vec<String>, cur: &mut Vec<SourceFile>, bytes: &mut u64, out: &mut Vec<_>| {
        if !cur.is_empty() {
            out.push((std::mem::take(labels), std::mem::take(cur)));
        }
        *bytes = 0;
    };
    for (label, mut group) in groups {
        group.sort_by(|a, b| a.path.cmp(&b.path));
        let gbytes: u64 = group.iter().map(|f| f.size).sum();
        if !cur.is_empty() && (cur.len() + group.len() > max_files || cur_bytes + gbytes > max_bytes) {
            flush(&mut cur_labels, &mut cur, &mut cur_bytes, &mut pending);
        }
        if group.len() > max_files || gbytes > max_bytes {
            // Split one big partition.
            for f in group {
                if !cur.is_empty() && (cur.len() + 1 > max_files || cur_bytes + f.size > max_bytes) {
                    flush(&mut cur_labels, &mut cur, &mut cur_bytes, &mut pending);
                }
                if cur_labels.last() != Some(&label) {
                    cur_labels.push(label.clone());
                }
                cur_bytes += f.size;
                cur.push(f);
            }
            continue;
        }
        cur_labels.push(label);
        cur_bytes += gbytes;
        cur.extend(group);
    }
    flush(&mut cur_labels, &mut cur, &mut cur_bytes, &mut pending);
    let of = pending.len();
    pending
        .into_iter()
        .enumerate()
        .map(|(index, (labels, files))| {
            let paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
            let label = match labels.len() {
                0 => String::new(),
                1 => labels[0].clone(),
                n => format!("{} .. {} ({n} partitions)", labels[0], labels[n - 1]),
            };
            Batch {
                key: format!("files:{}", stable_hash(&paths)),
                index,
                of,
                label,
                scope: BatchScope::Files(files),
            }
        })
        .collect()
}

/// One distinct value of a batch column, as returned by
/// [`crate::sql::distinct_values_sql`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DistinctValue {
    pub text: Option<String>,
}

/// Batches for a relation source: one per distinct tuple of `cols` (in the
/// order given), or a single `All` batch when there are no batch columns.
pub fn relation_batches(cols: &[String], rows: &[Vec<DistinctValue>]) -> Vec<Batch> {
    if cols.is_empty() || rows.is_empty() {
        return vec![Batch {
            key: "all".into(),
            index: 0,
            of: 1,
            label: "<all rows>".into(),
            scope: BatchScope::All,
        }];
    }
    let of = rows.len();
    rows.iter()
        .enumerate()
        .map(|(index, row)| {
            let mut preds = vec![];
            let mut labels = vec![];
            for (c, v) in cols.iter().zip(row) {
                let q = format!("{SRC}.{}", quote_ident(c));
                match &v.text {
                    None => {
                        preds.push(format!("{q} IS NULL"));
                        labels.push(format!("{c}=NULL"));
                    }
                    Some(t) => {
                        preds.push(format!("CAST({q} AS VARCHAR) = {}", sql_str(t)));
                        labels.push(format!("{c}={t}"));
                    }
                }
            }
            let label = labels.join("/");
            let parts: Vec<String> = row
                .iter()
                .map(|v| {
                    v.text
                        .clone()
                        .map(|t| format!("v:{t}"))
                        .unwrap_or_else(|| "null".into())
                })
                .collect();
            let mut keyparts: Vec<&str> = cols.iter().map(String::as_str).collect();
            keyparts.extend(parts.iter().map(String::as_str));
            Batch {
                key: format!("rows:{}", stable_hash(&keyparts)),
                index,
                of,
                label,
                scope: BatchScope::Filter {
                    predicate: preds.join(" AND "),
                },
            }
        })
        .collect()
}
