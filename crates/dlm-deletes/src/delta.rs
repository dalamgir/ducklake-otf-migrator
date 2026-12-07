//! Delta deletion vectors (`deletionVector` descriptors).
//!
//! Rules from delta-kernel-rs `kernel/src/actions/deletion_vector.rs`:
//!
//! * `i`: `pathOrInlineDv` is Z85 of `magic + portable roaring` (no length
//!   prefix, no CRC); `sizeInBytes` is the payload length, no offset allowed.
//! * `u`: `<random prefix, optional><20-char Z85 uuid>`, resolved to
//!   `<table_root>/<prefix>/deletion_vector_<uuid>.bin`
//!   (`decode_uuid_relative_path`, `DeletionVectorPath::relative_path`).
//! * `p`: an absolute URL (`Url::parse` in kernel `absolute_path`).
//!
//! Both file forms are URIs: the kernel keeps them as `Url`s and the object
//! store percent-decodes the path once, so `my%20dir` is the directory
//! `my dir`. `ObjectUrl` keeps keys raw, hence
//! [`ObjectUrl::join_uri_encoded`] here.
//!
//! A DV file starts with a 1-byte version (`1`), or with `PFA1` when it is an
//! Iceberg Puffin file (kernel `validate_framing`). The blob at `offset`
//! (default 1) is `[size u32 BE][magic][bitmap][crc u32 BE]` with `size ==
//! sizeInBytes` (magic + bitmap) and the CRC over magic + bitmap.

use crate::dv;
use dlm_model::ids::ObjectUrl;
use dlm_model::table::{DeltaDvDescriptor, PositionSet};
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;

const PUFFIN_MAGIC: [u8; 4] = *b"PFA1";
/// When the blob starts within this many bytes of the file start, read from
/// byte 0 in the same request so the version/`PFA1` framing can be checked
/// too (one GET either way). Further in, the framing check is skipped.
const FRAMING_CHECK_WINDOW: u64 = 64 * 1024;

/// Where a `u` or `p` descriptor's file lives; `None` for inline.
pub fn dv_file_url(d: &DeltaDvDescriptor) -> Result<Option<ObjectUrl>> {
    match d.storage_type.as_str() {
        "i" => Ok(None),
        // kernel deletion_vector.rs absolute_path: `parent.join(suffix)`
        // for `u`, `Url::parse` for `p`; both decoded once on access.
        "u" => Ok(Some(
            d.table_root
                .as_dir()
                .join_uri_encoded(&relative_uuid_path(&d.path_or_inline_dv)?)?,
        )),
        "p" => Ok(Some(d.table_root.as_dir().join_uri_encoded(&d.path_or_inline_dv)?)),
        other => Err(DlmError::Unsupported(format!(
            "Delta deletion vector storage type '{other}'"
        ))),
    }
}

/// `<prefix><z85 uuid>` → `<prefix>/deletion_vector_<uuid>.bin` (no slash
/// when the prefix is empty). Kernel `decode_uuid_relative_path`.
pub fn relative_uuid_path(encoded: &str) -> Result<String> {
    let bytes = encoded.as_bytes();
    if bytes.len() < 20 {
        return Err(DlmError::InvalidSource(format!(
            "Delta DV path {encoded:?} is shorter than the 20-character Z85 uuid"
        )));
    }
    let split = bytes.len() - 20;
    let tail = std::str::from_utf8(&bytes[split..])
        .map_err(|_| DlmError::InvalidSource(format!("Delta DV path {encoded:?} is not ASCII")))?;
    let raw = dv::z85_decode(tail)?;
    let uuid = uuid::Uuid::from_slice(&raw).map_err(DlmError::other)?;
    let prefix = &encoded[..split];
    Ok(if prefix.is_empty() {
        format!("deletion_vector_{uuid}.bin")
    } else {
        format!("{prefix}/deletion_vector_{uuid}.bin")
    })
}

/// Read a Delta DV and check its cardinality against the descriptor.
pub async fn read_delta_dv(storage: &Storage, d: &DeltaDvDescriptor) -> Result<PositionSet> {
    let size = u64::try_from(d.size_in_bytes)
        .map_err(|_| DlmError::InvalidSource(format!("Delta DV sizeInBytes {} is negative", d.size_in_bytes)))?;
    let set = match dv_file_url(d)? {
        None => {
            if d.offset.is_some() {
                return Err(DlmError::InvalidSource(
                    "inline Delta deletion vectors must not carry an offset".into(),
                ));
            }
            let mut raw = dv::z85_decode(&d.path_or_inline_dv)?;
            // Z85 pads to whole 4-byte groups; sizeInBytes is the true length.
            if (size as usize) <= raw.len() {
                raw.truncate(size as usize);
            } else {
                return Err(DlmError::InvalidSource(format!(
                    "inline Delta DV decodes to {} bytes, descriptor says {size}",
                    raw.len()
                )));
            }
            dv::decode_magic_and_vector(&raw, "inline Delta DV")?
        }
        Some(url) => {
            let offset = match d.offset {
                Some(o) if o < 0 => {
                    return Err(DlmError::InvalidSource(format!("Delta DV offset {o} is negative")));
                }
                Some(o) => o as u64,
                None => 1,
            };
            let blob_len = 4 + size + 4;
            let what = format!("{url}@{offset}");
            let blob = if offset < FRAMING_CHECK_WINDOW {
                let bytes = storage.get_range(&url, 0..offset + blob_len).await?;
                check_framing(&bytes, offset, &what)?;
                bytes.slice(offset as usize..)
            } else {
                storage.get_range(&url, offset..offset + blob_len).await?
            };
            if (blob.len() as u64) < blob_len {
                return Err(DlmError::InvalidSource(format!(
                    "Delta DV {what}: expected {blob_len} bytes, got {}",
                    blob.len()
                )));
            }
            let declared = u32::from_be_bytes(blob[..4].try_into().unwrap()) as u64;
            if declared != size {
                return Err(DlmError::InvalidSource(format!(
                    "Delta DV {what}: size mismatch, log says {size}, file says {declared}"
                )));
            }
            dv::decode_framed_blob(&blob, &what)?
        }
    };
    let card = set.0.len();
    if d.cardinality < 0 || card != d.cardinality as u64 {
        return Err(DlmError::Invariant(format!(
            "Delta DV {} ({}): descriptor cardinality {} but the bitmap holds {card} positions",
            d.path_or_inline_dv, d.storage_type, d.cardinality
        )));
    }
    Ok(set)
}

fn check_framing(bytes: &[u8], offset: u64, what: &str) -> Result<()> {
    if bytes.starts_with(&PUFFIN_MAGIC) {
        if offset < PUFFIN_MAGIC.len() as u64 {
            return Err(DlmError::InvalidSource(format!(
                "Delta DV {what}: Puffin-framed DV needs an offset >= 4"
            )));
        }
        return Ok(());
    }
    match bytes.first() {
        Some(1) => Ok(()),
        v => Err(DlmError::InvalidSource(format!(
            "Delta DV {what}: invalid DV file version {v:?}, expected 1"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_paths_match_the_kernel() {
        // kernel deletion_vector.rs `relative_path` doc examples.
        assert_eq!(
            relative_uuid_path("ab^-aqEH.-t@S}K{vb[*k^").unwrap(),
            "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
        );
        assert_eq!(
            relative_uuid_path("vBn[lx{q8@P<9BNH/isA").unwrap(),
            "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin"
        );
        assert!(relative_uuid_path("short").is_err());
    }

    #[test]
    fn urls_per_storage_type() {
        let root = ObjectUrl::parse("s3a://bucket/tbl").unwrap();
        let mk = |t: &str, p: &str| DeltaDvDescriptor {
            storage_type: t.into(),
            path_or_inline_dv: p.into(),
            offset: Some(1),
            size_in_bytes: 36,
            cardinality: 2,
            table_root: root.clone(),
        };
        assert_eq!(
            dv_file_url(&mk("u", "ab^-aqEH.-t@S}K{vb[*k^"))
                .unwrap()
                .unwrap()
                .as_str(),
            "s3://bucket/tbl/ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
        );
        assert_eq!(
            dv_file_url(&mk("p", "s3a://other/x.bin")).unwrap().unwrap().as_str(),
            "s3://other/x.bin"
        );
        // `p` paths are URI-encoded: decoded exactly once.
        assert_eq!(
            dv_file_url(&mk("p", "s3://other/my%20dir/a%2525b.bin"))
                .unwrap()
                .unwrap()
                .as_str(),
            "s3://other/my dir/a%25b.bin"
        );
        assert_eq!(
            dv_file_url(&mk("p", "file:///data/my%20table/dv.bin"))
                .unwrap()
                .unwrap()
                .as_str(),
            "file:///data/my table/dv.bin"
        );
        assert_eq!(dv_file_url(&mk("i", "xxxxx")).unwrap(), None);
        assert!(dv_file_url(&mk("q", "x")).is_err());
    }
}
