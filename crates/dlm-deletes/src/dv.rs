//! Deletion-vector blobs shared by Iceberg v3 and Delta, plus Z85.
//!
//! The blob is byte-identical in both formats (delta-kernel-rs
//! `kernel/tests/data/deletion-vector-puffin/README.md`):
//!
//! ```text
//! [length: u32 BE][magic: D1 D3 39 64][portable 64-bit roaring][crc32: u32 BE]
//! ```
//!
//! `length` counts magic + vector; the CRC-32 (ISO-HDLC, i.e. zlib's) covers
//! magic + vector. Sources: iceberg-rust `crates/iceberg/src/delete_vector.rs`
//! (`DeleteVector::deserialize`, `frame_dv_blob`, `decode_roaring_directory`)
//! and delta-kernel-rs `kernel/src/actions/deletion_vector.rs`
//! (`DeletionVectorDescriptor::read`).

use dlm_model::table::PositionSet;
use dlm_model::{DlmError, Result};
use roaring::{RoaringBitmap, RoaringTreemap};

/// `D1 D3 39 64`, i.e. 1681511377 read little-endian (Delta
/// `ROARING_BITMAP_PORTABLE_MAGIC`, Iceberg `DV_MAGIC`).
pub const DV_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
/// Delta's native (non-portable) roaring magic; not supported by Delta
/// readers either (delta-kernel-rs `ROARING_BITMAP_NATIVE_MAGIC`).
pub const DV_NATIVE_MAGIC: u32 = 1681511376;
const LEN_BYTES: usize = 4;
const CRC_BYTES: usize = 4;
const MIN_BLOB: usize = LEN_BYTES + DV_MAGIC.len() + CRC_BYTES;

/// Decode a full framed blob (length prefix through CRC). `what` names the
/// source for error messages.
pub fn decode_framed_blob(blob: &[u8], what: &str) -> Result<PositionSet> {
    if blob.len() < MIN_BLOB {
        return Err(invalid(
            what,
            format!("blob is {} bytes, shorter than {MIN_BLOB}", blob.len()),
        ));
    }
    let declared = u32::from_be_bytes(blob[..4].try_into().unwrap()) as usize;
    let body = &blob[LEN_BYTES..blob.len() - CRC_BYTES];
    if declared != body.len() {
        return Err(invalid(
            what,
            format!("length prefix is {declared}, expected {}", body.len()),
        ));
    }
    let stored = u32::from_be_bytes(blob[blob.len() - CRC_BYTES..].try_into().unwrap());
    let computed = crc32fast::hash(body);
    if stored != computed {
        return Err(invalid(
            what,
            format!("CRC mismatch: computed {computed:#010x}, stored {stored:#010x}"),
        ));
    }
    decode_magic_and_vector(body, what)
}

/// Decode `magic + portable roaring` (the body of a framed blob, and the whole
/// payload of a Delta inline DV).
pub fn decode_magic_and_vector(body: &[u8], what: &str) -> Result<PositionSet> {
    if body.len() < 4 {
        return Err(invalid(what, "payload must contain at least 4 bytes".into()));
    }
    let magic = &body[..4];
    if magic != DV_MAGIC {
        let m = u32::from_le_bytes(magic.try_into().unwrap());
        if m == DV_NATIVE_MAGIC {
            return Err(DlmError::Unsupported(format!(
                "{what}: native (non-portable) roaring serialization in deletion vectors"
            )));
        }
        return Err(invalid(
            what,
            format!("magic mismatch: {magic:02x?}, expected {DV_MAGIC:02x?}"),
        ));
    }
    decode_portable_roaring64(&body[4..], what)
}

/// The portable 64-bit roaring format: `u64 LE` bitmap count, then per
/// bitmap a `u32 LE` key followed by a portable 32-bit roaring bitmap. Keys
/// must be strictly ascending (Puffin spec; iceberg-rust rejects duplicates
/// and disorder instead of letting `RoaringTreemap::deserialize_from`
/// silently keep the last duplicate).
pub fn decode_portable_roaring64(mut buf: &[u8], what: &str) -> Result<PositionSet> {
    let count = take_u64_le(&mut buf).ok_or_else(|| invalid(what, "truncated roaring header".into()))?;
    if count > u32::MAX as u64 {
        return Err(invalid(what, format!("roaring bitmap count {count} exceeds 2^32-1")));
    }
    let mut bitmaps = Vec::with_capacity(count.min(1024) as usize);
    let mut last: Option<u32> = None;
    for _ in 0..count {
        let key = take_u32_le(&mut buf).ok_or_else(|| invalid(what, "truncated roaring key".into()))?;
        if let Some(l) = last
            && key <= l
        {
            return Err(invalid(
                what,
                format!("roaring keys must be strictly ascending, got {key} after {l}"),
            ));
        }
        last = Some(key);
        let bm =
            RoaringBitmap::deserialize_from(&mut buf).map_err(|e| invalid(what, format!("bad roaring bitmap: {e}")))?;
        bitmaps.push((key, bm));
    }
    Ok(PositionSet(RoaringTreemap::from_bitmaps(bitmaps)))
}

/// Serialize positions as `magic + portable roaring` (Delta inline payload,
/// body of a framed blob).
pub fn encode_magic_and_vector(set: &PositionSet) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + set.0.serialized_size());
    out.extend_from_slice(&DV_MAGIC);
    // RoaringTreemap's portable serialization is exactly the Iceberg/Delta
    // layout (u64 count, then key + 32-bit portable bitmap per entry).
    set.0.serialize_into(&mut out).expect("writing to a Vec cannot fail");
    out
}

/// Frame positions as a full blob (iceberg-rust `frame_dv_blob`).
pub fn encode_framed_blob(set: &PositionSet) -> Vec<u8> {
    let body = encode_magic_and_vector(set);
    let mut blob = Vec::with_capacity(body.len() + 8);
    blob.extend_from_slice(&(body.len() as u32).to_be_bytes());
    blob.extend_from_slice(&body);
    blob.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
    blob
}

fn take_u64_le(buf: &mut &[u8]) -> Option<u64> {
    let (h, t) = buf.split_first_chunk::<8>()?;
    *buf = t;
    Some(u64::from_le_bytes(*h))
}

fn take_u32_le(buf: &mut &[u8]) -> Option<u32> {
    let (h, t) = buf.split_first_chunk::<4>()?;
    *buf = t;
    Some(u32::from_le_bytes(*h))
}

fn invalid(what: &str, msg: String) -> DlmError {
    DlmError::InvalidSource(format!("deletion vector {what}: {msg}"))
}

const Z85_ALPHABET: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Z85 (ZeroMQ RFC 32) decode. Input length must be a multiple of 5; every 5
/// characters become 4 bytes, big-endian. Delta pads inline payloads to a
/// multiple of 4 bytes and truncates to `sizeInBytes` after decoding (Delta
/// PROTOCOL.md "Deletion Vector Descriptor"; Spark `Base85Codec`).
pub fn z85_decode(text: &str) -> Result<Vec<u8>> {
    let bytes = text.as_bytes();
    if bytes.len() % 5 != 0 {
        return Err(DlmError::InvalidSource(format!(
            "Z85 string length must be a multiple of 5, got {}",
            bytes.len()
        )));
    }
    let mut table = [0xFFu8; 256];
    for (i, c) in Z85_ALPHABET.iter().enumerate() {
        table[*c as usize] = i as u8;
    }
    let mut out = Vec::with_capacity(bytes.len() / 5 * 4);
    for chunk in bytes.chunks_exact(5) {
        let mut v: u64 = 0;
        for c in chunk {
            let d = table[*c as usize];
            if d == 0xFF {
                return Err(DlmError::InvalidSource(format!(
                    "invalid Z85 character {:?}",
                    *c as char
                )));
            }
            v = v * 85 + d as u64;
        }
        if v > u32::MAX as u64 {
            return Err(DlmError::InvalidSource("Z85 group overflows 32 bits".into()));
        }
        out.extend_from_slice(&(v as u32).to_be_bytes());
    }
    Ok(out)
}

/// Z85 encode (input length must be a multiple of 4). Used by tests.
pub fn z85_encode(data: &[u8]) -> Result<String> {
    if data.len() % 4 != 0 {
        return Err(DlmError::Other(format!(
            "Z85 input length must be a multiple of 4, got {}",
            data.len()
        )));
    }
    let mut out = String::with_capacity(data.len() / 4 * 5);
    for chunk in data.chunks_exact(4) {
        let mut v = u32::from_be_bytes(chunk.try_into().unwrap()) as u64;
        let mut five = [0u8; 5];
        for slot in five.iter_mut().rev() {
            *slot = Z85_ALPHABET[(v % 85) as usize];
            v /= 85;
        }
        out.push_str(std::str::from_utf8(&five).unwrap());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(v: &[u64]) -> PositionSet {
        PositionSet(v.iter().copied().collect())
    }

    #[test]
    fn magic_is_the_delta_constant() {
        assert_eq!(u32::from_le_bytes(DV_MAGIC), 1681511377);
    }

    #[test]
    fn z85_round_trip_and_rfc_vector() {
        // RFC 32 test vector.
        let raw = [0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B];
        assert_eq!(z85_encode(&raw).unwrap(), "HelloWorld");
        assert_eq!(z85_decode("HelloWorld").unwrap(), raw);
        assert!(z85_decode("Hell").is_err());
        assert!(z85_decode("Hell~").is_err());
    }

    #[test]
    fn framed_blob_round_trips_across_the_32_bit_boundary() {
        let s = set(&[0, 5, 65_536, 1 << 32, (1 << 32) + 7, 1 << 40]);
        let blob = encode_framed_blob(&s);
        assert_eq!(decode_framed_blob(&blob, "t").unwrap(), s);
    }

    #[test]
    fn framed_blob_rejects_corruption() {
        let s = set(&[1, 2, 3]);
        let good = encode_framed_blob(&s);
        let mut bad_crc = good.clone();
        let n = bad_crc.len();
        bad_crc[n - 1] ^= 1;
        assert!(
            decode_framed_blob(&bad_crc, "t")
                .unwrap_err()
                .to_string()
                .contains("CRC")
        );
        let mut bad_len = good.clone();
        bad_len[3] ^= 1;
        assert!(
            decode_framed_blob(&bad_len, "t")
                .unwrap_err()
                .to_string()
                .contains("length")
        );
        // Magic changed and CRC recomputed: magic check fires.
        let mut body = encode_magic_and_vector(&s);
        body[0] = 0;
        let mut blob = (body.len() as u32).to_be_bytes().to_vec();
        blob.extend_from_slice(&body);
        blob.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
        assert!(
            decode_framed_blob(&blob, "t")
                .unwrap_err()
                .to_string()
                .contains("magic")
        );
        assert!(decode_framed_blob(&good[..8], "t").is_err());
    }

    #[test]
    fn rejects_unordered_keys() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&2u64.to_le_bytes());
        for key in [3u32, 1u32] {
            buf.extend_from_slice(&key.to_le_bytes());
            let bm: RoaringBitmap = [1u32].into_iter().collect();
            bm.serialize_into(&mut buf).unwrap();
        }
        assert!(
            decode_portable_roaring64(&buf, "t")
                .unwrap_err()
                .to_string()
                .contains("ascending")
        );
    }

    #[test]
    fn native_magic_is_unsupported() {
        let mut body = DV_NATIVE_MAGIC.to_le_bytes().to_vec();
        body.extend_from_slice(&0u64.to_le_bytes());
        assert!(matches!(
            decode_magic_and_vector(&body, "t"),
            Err(DlmError::Unsupported(_))
        ));
    }
}
