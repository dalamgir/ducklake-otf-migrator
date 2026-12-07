//! Finding and loading the current metadata.json.
//!
//! Order: the locator's `metadata_location`; else `metadata/version-hint.text`
//! (Hadoop tables: a version number, or a file name); else the highest
//! versioned file in `metadata/` (`vN.metadata.json` or
//! `NNNNN-<uuid>.metadata.json`, optionally gzip-compressed).

use dlm_model::ids::ObjectUrl;
use dlm_model::table::TableLocator;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use std::io::Read;

/// The version number a metadata file name encodes, if it is one.
pub fn metadata_version(file_name: &str) -> Option<u64> {
    let stem = file_name
        .strip_suffix(".metadata.json")
        .or_else(|| file_name.strip_suffix(".metadata.json.gz"))
        .map(|s| s.strip_suffix(".gz").unwrap_or(s))?;
    if let Some(n) = stem.strip_prefix('v') {
        return n.parse().ok();
    }
    // NNNNN-<uuid>
    let (n, rest) = stem.split_once('-')?;
    if rest.is_empty() || n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    n.parse().ok()
}

fn file_name(u: &ObjectUrl) -> &str {
    u.as_str().rsplit('/').next().unwrap_or("")
}

/// Resolve the metadata.json URL for a table.
pub async fn find_metadata(storage: &Storage, loc: &TableLocator) -> Result<ObjectUrl> {
    if let Some(m) = &loc.metadata_location {
        return Ok(m.clone());
    }
    let meta_dir = loc.location.join("metadata")?;
    let hint = meta_dir.join("version-hint.text")?;
    if storage.exists(&hint).await? {
        let text = storage.get(&hint).await?;
        let text = String::from_utf8_lossy(&text).trim().to_string();
        let candidates: Vec<ObjectUrl> = if let Ok(n) = text.parse::<u64>() {
            vec![
                meta_dir.join(&format!("v{n}.metadata.json"))?,
                meta_dir.join(&format!("v{n}.gz.metadata.json"))?,
            ]
        } else if !text.is_empty() {
            vec![meta_dir.join(&text)?]
        } else {
            vec![]
        };
        for c in candidates {
            if storage.exists(&c).await? {
                return Ok(c);
            }
        }
        tracing::warn!(hint = %hint, "version-hint.text does not name an existing metadata file; listing metadata/");
    }
    let listed = storage.list(&meta_dir).await?;
    listed
        .into_iter()
        .filter(|m| m.url.relative_to(&meta_dir).is_some_and(|r| !r.contains('/')))
        .filter_map(|m| metadata_version(file_name(&m.url)).map(|v| (v, m.url)))
        .max_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)))
        .map(|(_, u)| u)
        .ok_or_else(|| {
            DlmError::InvalidSource(format!(
                "no Iceberg metadata found under {meta_dir} (no version-hint.text, no *.metadata.json)"
            ))
        })
}

/// Fetch metadata.json bytes, gunzipping when compressed.
pub async fn read_metadata(storage: &Storage, url: &ObjectUrl) -> Result<Vec<u8>> {
    let bytes = storage.get(url).await?;
    if bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b {
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(&bytes[..])
            .read_to_end(&mut out)
            .map_err(|e| DlmError::InvalidSource(format!("{url}: gzip: {e}")))?;
        return Ok(out);
    }
    Ok(bytes.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_metadata_versions() {
        assert_eq!(metadata_version("v12.metadata.json"), Some(12));
        assert_eq!(metadata_version("v3.gz.metadata.json"), Some(3));
        assert_eq!(
            metadata_version("00007-1b2c3d4e-0000-4000-8000-000000000000.metadata.json"),
            Some(7)
        );
        assert_eq!(metadata_version("00007-abc.metadata.json.gz"), Some(7));
        assert_eq!(metadata_version("snap-1.avro"), None);
        assert_eq!(metadata_version("version-hint.text"), None);
        assert_eq!(metadata_version("x-y.metadata.json"), None);
    }

    #[tokio::test]
    async fn finds_highest_or_hinted_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let s = Storage::local();
        let root = ObjectUrl::parse(dir.path().to_str().unwrap()).unwrap();
        let ident = dlm_model::ids::TableIdent::new(Vec::<String>::new(), "t");
        let loc = TableLocator::new(ident, dlm_model::table::SourceFormat::Iceberg, root.clone());
        for n in [
            "00001-a.metadata.json",
            "00010-b.metadata.json",
            "00002-c.metadata.json",
        ] {
            s.put(
                &root.join(&format!("metadata/{n}")).unwrap(),
                bytes::Bytes::from_static(b"{}"),
            )
            .await
            .unwrap();
        }
        let got = find_metadata(&s, &loc).await.unwrap();
        assert!(got.as_str().ends_with("00010-b.metadata.json"));
        s.put(
            &root.join("metadata/v4.metadata.json").unwrap(),
            bytes::Bytes::from_static(b"{}"),
        )
        .await
        .unwrap();
        s.put(
            &root.join("metadata/version-hint.text").unwrap(),
            bytes::Bytes::from_static(b"4\n"),
        )
        .await
        .unwrap();
        let got = find_metadata(&s, &loc).await.unwrap();
        assert!(got.as_str().ends_with("v4.metadata.json"));
    }
}
