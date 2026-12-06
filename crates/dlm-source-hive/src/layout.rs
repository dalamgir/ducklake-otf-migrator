//! Partition directory layout and listing hygiene.
//!
//! DuckLake reads name-mapped partition columns (`is_partition`) from the
//! data file's path only (ducklake_multi_file_reader.cpp MapColumns calls
//! `HivePartitioning::Parse(file.path)`), never from
//! `ducklake_file_partition_value`. So a Hive partition is metadata-only
//! exactly when DuckDB's own path parser, run over the file's full path,
//! yields every partition key with the catalog's value. [`parse_hive_path`]
//! ports `HivePartitioning::Parse` and [`unescape`] its `Unescape`
//! (duckdb/duckdb src/common/hive_partitioning.cpp, 604c21e), including the
//! quirk that the first `key=value` segment for a key wins.

use std::collections::BTreeMap;

/// `HivePartitioning::Parse`: every `key=value` directory segment of `path`
/// (the last segment, the file name, is not a directory and is skipped). A
/// segment with two `=` is not a partition. The first occurrence of a key wins.
pub fn parse_hive_path(path: &str) -> BTreeMap<String, String> {
    let b = path.as_bytes();
    let mut out = BTreeMap::new();
    let mut start = 0usize;
    let mut eq = 0usize;
    let mut candidate = true;
    for c in 0..b.len() {
        if b[c] == b'?' || b[c] == b'\n' {
            candidate = false;
        }
        if b[c] == b'\\' || b[c] == b'/' {
            if candidate && eq > start {
                let key = path[start..eq].to_string();
                let value = path[eq + 1..c].to_string();
                out.entry(key).or_insert(value);
            }
            start = c + 1;
            candidate = true;
        } else if b[c] == b'=' {
            if eq > start {
                candidate = false;
            }
            eq = c;
        }
    }
    out
}

/// `HivePartitioning::Unescape` (`StringUtil::URLDecode`, no `+` to space).
pub fn unescape(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let h = (b[i + 1] as char).to_digit(16);
            let l = (b[i + 2] as char).to_digit(16);
            if let (Some(h), Some(l)) = (h, l) {
                out.push((h * 16 + l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_string())
}

/// Why a listed object is not registered, or `None` to keep it. `rel` is
/// the path relative to the partition (or table) location.
///
/// Excluded: anything under or named `_*` or `.*` (`_temporary`,
/// `_SUCCESS`, `_committed_*`, `.hive-staging*`, `.spark-staging*`, `.crc`
/// side files: Hive's and Spark's `FileUtils.HIDDEN_FILES_PATH_FILTER`) and
/// zero-byte files.
pub fn exclusion_reason(rel: &str, size: u64) -> Option<&'static str> {
    let segs: Vec<&str> = rel.split('/').collect();
    let (name, dirs) = segs.split_last()?;
    for d in dirs {
        if d.starts_with(".hive-staging") || d.starts_with(".spark-staging") {
            return Some("staging directory");
        }
        if *d == "_temporary" {
            return Some("temporary directory");
        }
        if d.starts_with('_') || d.starts_with('.') {
            return Some("hidden directory");
        }
    }
    if *name == "_SUCCESS" {
        return Some("job marker");
    }
    if name.starts_with('_') || name.starts_with('.') {
        return Some("hidden file");
    }
    if size == 0 {
        return Some("zero-byte file");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_matches_duckdb() {
        let m = parse_hive_path("s3://b/t/dt=2024-01-01/region=eu/part-0.parquet");
        assert_eq!(m["dt"], "2024-01-01");
        assert_eq!(m["region"], "eu");
        assert_eq!(m.len(), 2);
        // File names are not partitions; double `=` is not a partition.
        let m = parse_hive_path("/t/a=b=c/k=1/x=y.parquet");
        assert_eq!(m.len(), 1);
        assert_eq!(m["k"], "1");
        // First occurrence wins.
        let m = parse_hive_path("/root/k=old/t/k=new/f.parquet");
        assert_eq!(m["k"], "old");
        assert_eq!(parse_hive_path("/t/k=/f")["k"], "");
    }

    #[test]
    fn unescapes() {
        assert_eq!(unescape("a%3Ab%2Fc"), "a:b/c");
        assert_eq!(unescape("100%"), "100%");
        assert_eq!(unescape("a+b"), "a+b");
    }

    #[test]
    fn exclusions() {
        assert_eq!(exclusion_reason("_SUCCESS", 0), Some("job marker"));
        assert_eq!(
            exclusion_reason("_temporary/0/part-0.parquet", 10),
            Some("temporary directory")
        );
        assert_eq!(
            exclusion_reason(".hive-staging_hive_2024/-ext-10000/000000_0", 10),
            Some("staging directory")
        );
        assert_eq!(exclusion_reason(".part-0.parquet.crc", 10), Some("hidden file"));
        assert_eq!(exclusion_reason("part-0.parquet", 0), Some("zero-byte file"));
        assert_eq!(exclusion_reason("part-0.parquet", 10), None);
        assert_eq!(exclusion_reason("HIVE_UNION_SUBDIR_1/000000_0", 10), None);
    }
}
