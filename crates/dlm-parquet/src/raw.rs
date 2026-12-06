//! A minimal Thrift compact-protocol scan of `FileMetaData` for the few fields
//! `parquet` 58 does not expose faithfully:
//!
//! * `Statistics.is_min_value_exact` / `is_max_value_exact` (fields 8/7):
//!   parquet-rs maps an absent flag to `false` for BYTE_ARRAY and
//!   FIXED_LEN_BYTE_ARRAY and ignores the flag for fixed-width types
//!   (`file/metadata/thrift/mod.rs` `convert_stats`), so "absent" and
//!   "explicitly false" can't be told apart through its API.
//! * `Statistics.nan_count` (field 9, parquet-format 2.11+), which parquet-rs
//!   58 does not decode at all.
//! * `FileMetaData.column_orders` union field ids (1 TYPE_ORDER,
//!   2 IEEE_754_TOTAL_ORDER, 3 INT96_TIMESTAMP_ORDER); parquet-rs reports 2 and
//!   3 as `ColumnOrder::UNKNOWN`.
//!
//! Field ids are from parquet-format `src/main/thrift/parquet.thrift`:
//! FileMetaData{4: row_groups, 7: column_orders}, RowGroup{1: columns},
//! ColumnChunk{3: meta_data}, ColumnMetaData{12: statistics}.

use dlm_model::{DlmError, Result};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RawChunkStats {
    pub min_exact: Option<bool>,
    pub max_exact: Option<bool>,
    pub nan_count: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RawFooter {
    /// Union field id per leaf column, if the file has `column_orders`.
    pub column_orders: Option<Vec<i16>>,
    /// `[row_group][column]`.
    pub chunks: Vec<Vec<RawChunkStats>>,
}

// Compact protocol type ids.
const T_STOP: u8 = 0;
const T_TRUE: u8 = 1;
const T_FALSE: u8 = 2;
const T_BYTE: u8 = 3;
const T_I16: u8 = 4;
const T_I32: u8 = 5;
const T_I64: u8 = 6;
const T_DOUBLE: u8 = 7;
const T_BINARY: u8 = 8;
const T_LIST: u8 = 9;
const T_SET: u8 = 10;
const T_MAP: u8 = 11;
const T_STRUCT: u8 = 12;
const T_UUID: u8 = 13;

const MAX_DEPTH: usize = 64;

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

fn err(msg: &str) -> DlmError {
    DlmError::InvalidSource(format!("parquet footer thrift: {msg}"))
}

impl<'a> Reader<'a> {
    fn byte(&mut self) -> Result<u8> {
        let b = *self.buf.get(self.pos).ok_or_else(|| err("unexpected end"))?;
        self.pos += 1;
        Ok(b)
    }

    fn advance(&mut self, n: usize) -> Result<()> {
        if self.buf.len() - self.pos < n {
            return Err(err("length past end"));
        }
        self.pos += n;
        Ok(())
    }

    fn varint(&mut self) -> Result<u64> {
        let mut out: u64 = 0;
        for shift in (0..70).step_by(7) {
            let b = self.byte()?;
            if shift < 64 {
                out |= u64::from(b & 0x7f) << shift;
            }
            if b & 0x80 == 0 {
                return Ok(out);
            }
        }
        Err(err("varint too long"))
    }

    fn zigzag(&mut self) -> Result<i64> {
        let v = self.varint()?;
        Ok((v >> 1) as i64 ^ -((v & 1) as i64))
    }

    /// Next field header: `(type, id)`, type `T_STOP` at the end of a struct.
    fn field(&mut self, last_id: i16) -> Result<(u8, i16)> {
        let b = self.byte()?;
        let ty = b & 0x0f;
        if ty == T_STOP {
            return Ok((T_STOP, 0));
        }
        let delta = (b >> 4) as i16;
        let id = if delta == 0 {
            self.zigzag()? as i16
        } else {
            last_id.wrapping_add(delta)
        };
        Ok((ty, id))
    }

    fn list_header(&mut self) -> Result<(u8, usize)> {
        let b = self.byte()?;
        let mut n = (b >> 4) as usize;
        if n == 15 {
            n = usize::try_from(self.varint()?).map_err(|_| err("list size"))?;
        }
        if n > self.buf.len() {
            return Err(err("list size past end"));
        }
        Ok((b & 0x0f, n))
    }

    /// Skip a value of type `ty`. `in_list` distinguishes list bools (1 byte)
    /// from field bools (no payload).
    fn skip(&mut self, ty: u8, in_list: bool, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(err("nesting too deep"));
        }
        match ty {
            T_TRUE | T_FALSE => {
                if in_list {
                    self.advance(1)?;
                }
            }
            T_BYTE => self.advance(1)?,
            T_I16 | T_I32 | T_I64 => {
                self.varint()?;
            }
            T_DOUBLE => self.advance(8)?,
            T_UUID => self.advance(16)?,
            T_BINARY => {
                let n = usize::try_from(self.varint()?).map_err(|_| err("binary length"))?;
                self.advance(n)?;
            }
            T_LIST | T_SET => {
                let (et, n) = self.list_header()?;
                for _ in 0..n {
                    self.skip(et, true, depth + 1)?;
                }
            }
            T_MAP => {
                let n = usize::try_from(self.varint()?).map_err(|_| err("map size"))?;
                if n > 0 {
                    let kv = self.byte()?;
                    for _ in 0..n {
                        self.skip(kv >> 4, true, depth + 1)?;
                        self.skip(kv & 0x0f, true, depth + 1)?;
                    }
                }
            }
            T_STRUCT => self.skip_struct(depth + 1)?,
            other => return Err(err(&format!("unknown type {other}"))),
        }
        Ok(())
    }

    fn skip_struct(&mut self, depth: usize) -> Result<()> {
        let mut last = 0;
        loop {
            let (ty, id) = self.field(last)?;
            if ty == T_STOP {
                return Ok(());
            }
            self.skip(ty, false, depth)?;
            last = id;
        }
    }

    /// Walk a struct, handing each field to `f`, which returns `false` to have
    /// the field skipped.
    fn walk_struct(&mut self, mut f: impl FnMut(&mut Self, u8, i16) -> Result<bool>) -> Result<()> {
        let mut last = 0;
        loop {
            let (ty, id) = self.field(last)?;
            if ty == T_STOP {
                return Ok(());
            }
            if !f(self, ty, id)? {
                self.skip(ty, false, 1)?;
            }
            last = id;
        }
    }

    fn list_of_structs<T>(&mut self, mut each: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let (et, n) = self.list_header()?;
        if et != T_STRUCT {
            return Err(err("expected list<struct>"));
        }
        (0..n).map(|_| each(self)).collect()
    }
}

fn statistics(r: &mut Reader<'_>) -> Result<RawChunkStats> {
    let mut s = RawChunkStats::default();
    r.walk_struct(|r, ty, id| {
        Ok(match (id, ty) {
            (7, T_TRUE | T_FALSE) => {
                s.max_exact = Some(ty == T_TRUE);
                true
            }
            (8, T_TRUE | T_FALSE) => {
                s.min_exact = Some(ty == T_TRUE);
                true
            }
            (9, T_I64 | T_I32) => {
                s.nan_count = Some(r.zigzag()?);
                true
            }
            _ => false,
        })
    })?;
    Ok(s)
}

fn column_meta(r: &mut Reader<'_>) -> Result<RawChunkStats> {
    let mut s = RawChunkStats::default();
    r.walk_struct(|r, ty, id| {
        if id == 12 && ty == T_STRUCT {
            s = statistics(r)?;
            Ok(true)
        } else {
            Ok(false)
        }
    })?;
    Ok(s)
}

fn column_chunk(r: &mut Reader<'_>) -> Result<RawChunkStats> {
    let mut s = RawChunkStats::default();
    r.walk_struct(|r, ty, id| {
        if id == 3 && ty == T_STRUCT {
            s = column_meta(r)?;
            Ok(true)
        } else {
            Ok(false)
        }
    })?;
    Ok(s)
}

fn row_group(r: &mut Reader<'_>) -> Result<Vec<RawChunkStats>> {
    let mut cols = Vec::new();
    r.walk_struct(|r, ty, id| {
        if id == 1 && ty == T_LIST {
            cols = r.list_of_structs(column_chunk)?;
            Ok(true)
        } else {
            Ok(false)
        }
    })?;
    Ok(cols)
}

fn column_order(r: &mut Reader<'_>) -> Result<i16> {
    let mut which = 0;
    r.walk_struct(|_, _, id| {
        if which == 0 {
            which = id;
        }
        Ok(false)
    })?;
    Ok(which)
}

/// Scan serialized `FileMetaData`.
pub(crate) fn scan(buf: &[u8]) -> Result<RawFooter> {
    let mut r = Reader { buf, pos: 0 };
    let mut out = RawFooter::default();
    r.walk_struct(|r, ty, id| match (id, ty) {
        (4, T_LIST) => {
            out.chunks = r.list_of_structs(row_group)?;
            Ok(true)
        }
        (7, T_LIST) => {
            out.column_orders = Some(r.list_of_structs(column_order)?);
            Ok(true)
        }
        _ => Ok(false),
    })?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_handwritten_metadata() {
        // FileMetaData {
        //   1: version i32 = 1,
        //   4: row_groups [ RowGroup { 1: columns [ ColumnChunk { 2: file_offset i64 = 0,
        //        3: ColumnMetaData { 12: Statistics { 1: max binary "b", 7: true, 8: false, 9: i64 3 } } } ] } ],
        //   6: created_by "x",
        //   7: column_orders [ ColumnOrder { 3: Int96TimestampOrder {} } ] }
        let buf: Vec<u8> = vec![
            0x15, 0x02, // field 1 i32 zigzag(1)=2
            0x39, 0x1c, // field 4 (delta 3) list, 1 x struct
            0x19, 0x1c, // RowGroup field 1 list, 1 x struct
            0x26, 0x00, // ColumnChunk field 2 i64 = 0
            0x1c, // field 3 (delta 1) struct ColumnMetaData
            0xcc, // field 12 (delta 12) struct Statistics
            0x18, 0x01, b'b', // field 1 binary "b"
            0x61, // field 7 (delta 6) true
            0x12, // field 8 (delta 1) false
            0x16, 0x06, // field 9 (delta 1) i64 zigzag(3)=6
            0x00, // end Statistics
            0x00, // end ColumnMetaData
            0x00, // end ColumnChunk
            0x00, // end RowGroup
            0x28, 0x01, b'x', // field 6 (delta 2 from 4) binary
            0x19, 0x1c, // field 7 list 1 x struct
            0x3c, 0x00, // union field 3 struct {} (empty)
            0x00, // end union
            0x00, // end FileMetaData
        ];
        let raw = scan(&buf).unwrap();
        assert_eq!(raw.column_orders, Some(vec![3]));
        assert_eq!(
            raw.chunks,
            vec![vec![RawChunkStats {
                min_exact: Some(false),
                max_exact: Some(true),
                nan_count: Some(3)
            }]]
        );
    }

    #[test]
    fn rejects_garbage() {
        assert!(scan(&[0x19, 0xfc, 0xff, 0xff, 0xff, 0xff, 0x0f]).is_err());
        assert!(scan(&[0x18, 0x7f]).is_err());
    }
}
