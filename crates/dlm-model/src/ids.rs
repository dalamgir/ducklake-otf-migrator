//! Identifiers: object URLs, table identifiers, timestamps.

use serde::{Deserialize, Serialize};
use std::fmt;

/// A normalised absolute object URL: `s3://bucket/key`, `gs://`, `az://`,
/// `abfss://`, `file:///abs/path`. `s3a://` and `s3n://` become `s3://`.
/// The key is kept exactly as given: Iceberg paths and Hive object keys are
/// raw (a Hive partition directory may literally be named `k=a%3Ab`), so no
/// percent-decoding happens here. Formats whose paths are URI-encoded (Delta
/// `add.path`) decode with [`ObjectUrl::join_uri_encoded`]. Bare absolute paths become
/// `file://` URLs.
///
/// Every data file and delete target is keyed by this, so an Iceberg position
/// delete naming `s3a://b/x.parquet` matches the data file `s3://b/x.parquet`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ObjectUrl(String);

impl ObjectUrl {
    /// Normalise `raw`. Fails on relative paths and empty input.
    pub fn parse(raw: &str) -> crate::Result<Self> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err(crate::DlmError::InvalidSource("empty object url".into()));
        }
        let (scheme, rest) = match raw.split_once("://") {
            Some((s, r)) => (s.to_ascii_lowercase(), r.to_string()),
            None if raw.starts_with('/') => ("file".to_string(), raw.to_string()),
            None if raw.starts_with("file:/") => ("file".to_string(), raw["file:".len()..].to_string()),
            None => {
                return Err(crate::DlmError::InvalidSource(format!(
                    "object url '{raw}' is relative; resolve it against the table root first"
                )));
            }
        };
        let scheme = match scheme.as_str() {
            "s3a" | "s3n" => "s3".to_string(),
            _ => scheme,
        };
        if scheme == "file" {
            // file:///abs -> rest "/abs"; file://host/abs is not supported.
            let path = if rest.starts_with('/') {
                rest
            } else {
                format!("/{rest}")
            };
            return Ok(ObjectUrl(format!("file://{path}")));
        }
        Ok(ObjectUrl(format!("{scheme}://{rest}")))
    }

    /// Join a relative path onto a directory URL (the table root).
    pub fn join(&self, relative: &str) -> crate::Result<Self> {
        // `file:/abs` (one slash, as Hadoop/Spark `add_files` writes it) is
        // absolute too; `parse` normalises it.
        if relative.contains("://") || relative.starts_with('/') || relative.starts_with("file:/") {
            return ObjectUrl::parse(relative);
        }
        let mut base = self.0.clone();
        if !base.ends_with('/') {
            base.push('/');
        }
        ObjectUrl::parse(&format!("{base}{relative}"))
    }

    /// Join a URI-encoded relative or absolute path (Delta `add.path`,
    /// `remove.path`, DV `p` paths): percent-decoded once, then joined.
    pub fn join_uri_encoded(&self, encoded: &str) -> crate::Result<Self> {
        self.join(&percent_decode(encoded))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn scheme(&self) -> &str {
        self.0.split_once("://").map(|(s, _)| s).unwrap_or("")
    }

    /// This URL as a directory (with exactly one trailing slash).
    pub fn as_dir(&self) -> ObjectUrl {
        let mut s = self.0.trim_end_matches('/').to_string();
        s.push('/');
        ObjectUrl(s)
    }

    /// If `self` lives under `root` (a directory), the path relative to it.
    pub fn relative_to(&self, root: &ObjectUrl) -> Option<&str> {
        let root = root.as_str();
        let root_len = root.trim_end_matches('/').len();
        let s = self.as_str();
        if s.len() > root_len + 1 && s.starts_with(&root[..root_len]) && s.as_bytes()[root_len] == b'/' {
            Some(&s[root_len + 1..])
        } else {
            None
        }
    }

    /// Local filesystem path for `file://` URLs.
    pub fn to_file_path(&self) -> Option<std::path::PathBuf> {
        self.0.strip_prefix("file://").map(std::path::PathBuf::from)
    }
}

impl fmt::Display for ObjectUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = |c: u8| (c as char).to_digit(16);
            if let (Some(h), Some(l)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push((h * 16 + l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_string())
}

/// A source table's identifier in its catalog: namespace levels plus name.
/// For catalog-less tables discovered by prefix scan, the namespace is empty
/// and the name is derived from the directory.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TableIdent {
    pub namespace: Vec<String>,
    pub name: String,
}

impl TableIdent {
    pub fn new(namespace: impl IntoIterator<Item = impl Into<String>>, name: impl Into<String>) -> Self {
        TableIdent {
            namespace: namespace.into_iter().map(Into::into).collect(),
            name: name.into(),
        }
    }
}

impl fmt::Display for TableIdent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for ns in &self.namespace {
            write!(f, "{ns}.")?;
        }
        f.write_str(&self.name)
    }
}

/// Microseconds since the Unix epoch, UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
#[serde(transparent)]
pub struct TimestampMicros(pub i64);

impl TimestampMicros {
    pub fn from_millis(ms: i64) -> Self {
        TimestampMicros(ms * 1000)
    }
    pub fn now() -> Self {
        let d = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        TimestampMicros(d.as_micros() as i64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalises_schemes_and_encoding() {
        assert_eq!(
            ObjectUrl::parse("s3a://b/k%3D1/x.parquet").unwrap().as_str(),
            "s3://b/k%3D1/x.parquet"
        );
        let root = ObjectUrl::parse("s3://b/t%25x").unwrap();
        assert_eq!(
            root.join_uri_encoded("p=a%3Ab/f.parquet").unwrap().as_str(),
            "s3://b/t%25x/p=a:b/f.parquet"
        );
        assert_eq!(ObjectUrl::parse("s3n://b/x").unwrap().as_str(), "s3://b/x");
        assert_eq!(
            ObjectUrl::parse("/tmp/t/x.parquet").unwrap().as_str(),
            "file:///tmp/t/x.parquet"
        );
        assert_eq!(ObjectUrl::parse("file:/tmp/x").unwrap().as_str(), "file:///tmp/x");
        assert_eq!(ObjectUrl::parse("file:///tmp/x").unwrap().as_str(), "file:///tmp/x");
        assert!(ObjectUrl::parse("data/x.parquet").is_err());
        assert_eq!(ObjectUrl::parse("s3://b/a%").unwrap().as_str(), "s3://b/a%");
    }

    #[test]
    fn join_and_relative() {
        let root = ObjectUrl::parse("s3://b/warehouse/t").unwrap();
        assert_eq!(
            root.join("file:/tmp/src/part-0.parquet").unwrap().as_str(),
            "file:///tmp/src/part-0.parquet"
        );
        let f = root.join("data/p=1/f.parquet").unwrap();
        assert_eq!(f.as_str(), "s3://b/warehouse/t/data/p=1/f.parquet");
        assert_eq!(f.relative_to(&root), Some("data/p=1/f.parquet"));
        assert_eq!(f.relative_to(&root.as_dir()), Some("data/p=1/f.parquet"));
        let other = ObjectUrl::parse("s3://b/warehouse/t2/f.parquet").unwrap();
        assert_eq!(other.relative_to(&root), None);
        assert_eq!(root.as_dir().as_str(), "s3://b/warehouse/t/");
    }
}
