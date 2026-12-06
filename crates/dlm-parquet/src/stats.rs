//! Typed conversion and cross-row-group aggregation of column statistics.
//!
//! # Rules (and where they come from)
//!
//! **Which bounds are usable**
//! * `min_value`/`max_value` are used as written. The deprecated `min`/`max`
//!   fields (parquet-rs reports them via `Statistics::is_min_max_deprecated`,
//!   set when both new fields are absent, `file/metadata/thrift/mod.rs`
//!   `convert_stats`) were written under signed byte/value comparison. They are
//!   used only when the column's sort order is SIGNED
//!   (`ColumnDescriptor::sort_order`), or, for BYTE_ARRAY /
//!   FIXED_LEN_BYTE_ARRAY, when min == max (duckdb
//!   `extension/parquet/parquet_statistics.cpp` `CanUseDeprecatedMinMax`;
//!   parquet-java `ParquetMetadataConverter.toParquetStatistics` writes the old
//!   fields only for SIGNED orders or min == max for the same reason). DuckDB
//!   also accepts unsigned integers here; we don't, because a signed
//!   comparison of UINT values is not a bound.
//! * Column order (parquet.thrift `ColumnOrder`): an unknown union member means
//!   "ignore min/max". INT96 bounds are used only under
//!   `INT96_TIMESTAMP_ORDER`; under TYPE_ORDER or no order the spec says to
//!   ignore them (duckdb `parquet_statistics.cpp`, `int96_invalid_stats.test`).
//! * Sort order UNDEFINED (INTERVAL, unknown/variant/geo types) → no bounds.
//! * Floats: a NaN bound is dropped; a +0.0 min becomes -0.0 and a -0.0 max
//!   becomes +0.0 (parquet.thrift ColumnOrder compatibility rules). A row group
//!   whose non-null values are all NaN (nan_count + null_count == num_values)
//!   contributes no bound.
//!
//! **Exactness** (`min_is_exact` / `max_is_exact`)
//! * Fixed-width physical types (BOOLEAN, INT32, INT64, INT96, FLOAT, DOUBLE)
//!   cannot be truncated: exact unless the file says otherwise. parquet-rs
//!   itself reports these as exact whenever the bound exists
//!   (`ValueStatistics::new` sets `is_*_value_exact = bound.is_some()`).
//! * BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY: the file's `is_*_value_exact` flag
//!   when present (read raw, see `raw.rs`, because parquet-rs maps absent to
//!   false). When absent, exact only if `created_by` names a writer that never
//!   truncates column-chunk statistics:
//!   - `parquet-mr` / parquet-java: `parquet.statistics.truncate.length`
//!     defaults to `Integer.MAX_VALUE` (`ParquetProperties.java`
//!     `DEFAULT_STATISTICS_TRUNCATE_LENGTH`); oversize stats are dropped, not
//!     cut (`toParquetStatistics`, `MAX_STATS_SIZE`). A writer configured with
//!     a truncate length would be misreported; that is a non-default setting.
//!   - `parquet-cpp` / `parquet-cpp-arrow`: oversize values are dropped
//!     (`EncodedStatistics::ApplyStatSizeLimits`), never truncated.
//!
//!   Everything else (parquet-rs truncates to 64 bytes by default,
//!   `DEFAULT_STATISTICS_TRUNCATE_LENGTH`; DuckDB truncates at 256 bytes,
//!   `parquet_write_stats.hpp` `MAX_STRING_STATISTICS_SIZE`; unknown writers)
//!   → inexact, matching duckdb's reader, which treats an absent flag as
//!   `TRUNCATED_STATS`.
//! * A truncated bound is only meaningful for byte-ordered types (strings,
//!   binary): an inexact DECIMAL/UUID/FLOAT16 bound stored in bytes is dropped
//!   (parquet-rs never truncates FLBA decimals but does truncate BYTE_ARRAY
//!   ones, `column/writer/mod.rs` `can_truncate_value`).
//! * Unit conversion that rounds (TIME/INT96 nanos → micros) floors a min and
//!   ceils a max and marks the bound inexact when a remainder was dropped.
//! * Across row groups: the smallest min (largest max) wins; on ties it is exact
//!   if any tied row group's bound is exact.

use crate::raw::RawChunkStats;
use dlm_model::footer::ColumnStats;
use dlm_model::value::Value;
use parquet::basic::{ConvertedType, LogicalType, SortOrder, TimeUnit, Type as PhysicalType};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::schema::types::ColumnDescriptor;
use std::cmp::Ordering;

/// Time units, coarsest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unit {
    Millis,
    Micros,
    Nanos,
}

/// What a leaf's values mean, from its logical type, else its converted
/// type, else its physical type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Bool,
    Int {
        signed: bool,
    },
    Float16,
    Float32,
    Float64,
    Decimal,
    Date,
    Time(Unit),
    Timestamp {
        unit: Unit,
        utc: bool,
    },
    Int96,
    String,
    Binary,
    Uuid,
    /// No bounds (INTERVAL, VARIANT, GEOMETRY, unknown annotations).
    Opaque,
}

fn unit(u: &TimeUnit) -> Unit {
    match u {
        TimeUnit::MILLIS => Unit::Millis,
        TimeUnit::MICROS => Unit::Micros,
        TimeUnit::NANOS => Unit::Nanos,
    }
}

pub(crate) fn kind(d: &ColumnDescriptor) -> Kind {
    if let Some(lt) = d.logical_type_ref() {
        return match lt {
            LogicalType::String | LogicalType::Enum | LogicalType::Json => Kind::String,
            LogicalType::Bson => Kind::Binary,
            LogicalType::Uuid => Kind::Uuid,
            LogicalType::Decimal { .. } => Kind::Decimal,
            LogicalType::Date => Kind::Date,
            LogicalType::Time { unit: u, .. } => Kind::Time(unit(u)),
            LogicalType::Timestamp {
                unit: u,
                is_adjusted_to_u_t_c,
            } => Kind::Timestamp {
                unit: unit(u),
                utc: *is_adjusted_to_u_t_c,
            },
            LogicalType::Integer { is_signed, .. } => Kind::Int { signed: *is_signed },
            LogicalType::Float16 => Kind::Float16,
            _ => Kind::Opaque,
        };
    }
    // Legacy converted types (LogicalTypes.md "Backward compatibility"):
    // TIMESTAMP_MILLIS/MICROS and TIME_* are UTC-adjusted.
    match d.converted_type() {
        ConvertedType::UTF8 | ConvertedType::ENUM | ConvertedType::JSON => Kind::String,
        ConvertedType::BSON => Kind::Binary,
        ConvertedType::DECIMAL => Kind::Decimal,
        ConvertedType::DATE => Kind::Date,
        ConvertedType::TIME_MILLIS => Kind::Time(Unit::Millis),
        ConvertedType::TIME_MICROS => Kind::Time(Unit::Micros),
        ConvertedType::TIMESTAMP_MILLIS => Kind::Timestamp {
            unit: Unit::Millis,
            utc: true,
        },
        ConvertedType::TIMESTAMP_MICROS => Kind::Timestamp {
            unit: Unit::Micros,
            utc: true,
        },
        ConvertedType::INT_8 | ConvertedType::INT_16 | ConvertedType::INT_32 | ConvertedType::INT_64 => {
            Kind::Int { signed: true }
        }
        ConvertedType::UINT_8 | ConvertedType::UINT_16 | ConvertedType::UINT_32 | ConvertedType::UINT_64 => {
            Kind::Int { signed: false }
        }
        ConvertedType::NONE => match d.physical_type() {
            PhysicalType::BOOLEAN => Kind::Bool,
            PhysicalType::INT32 | PhysicalType::INT64 => Kind::Int { signed: true },
            PhysicalType::INT96 => Kind::Int96,
            PhysicalType::FLOAT => Kind::Float32,
            PhysicalType::DOUBLE => Kind::Float64,
            PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => Kind::Binary,
        },
        _ => Kind::Opaque,
    }
}

/// Render the leaf's annotation, e.g. `STRING`, `DECIMAL(10,2)`,
/// `TIMESTAMP(MICROS,true)`, `INT(16,false)`; legacy converted types render
/// as their names (`UTF8`, `TIMESTAMP_MILLIS`, `DECIMAL(9,2)`).
pub(crate) fn render_logical(d: &ColumnDescriptor) -> Option<String> {
    let u = |u: &TimeUnit| match u {
        TimeUnit::MILLIS => "MILLIS",
        TimeUnit::MICROS => "MICROS",
        TimeUnit::NANOS => "NANOS",
    };
    if let Some(lt) = d.logical_type_ref() {
        return Some(match lt {
            LogicalType::String => "STRING".into(),
            LogicalType::Map => "MAP".into(),
            LogicalType::List => "LIST".into(),
            LogicalType::Enum => "ENUM".into(),
            LogicalType::Decimal { scale, precision } => format!("DECIMAL({precision},{scale})"),
            LogicalType::Date => "DATE".into(),
            LogicalType::Time {
                is_adjusted_to_u_t_c,
                unit,
            } => format!("TIME({},{is_adjusted_to_u_t_c})", u(unit)),
            LogicalType::Timestamp {
                is_adjusted_to_u_t_c,
                unit,
            } => format!("TIMESTAMP({},{is_adjusted_to_u_t_c})", u(unit)),
            LogicalType::Integer { bit_width, is_signed } => format!("INT({bit_width},{is_signed})"),
            LogicalType::Unknown => "UNKNOWN".into(),
            LogicalType::Json => "JSON".into(),
            LogicalType::Bson => "BSON".into(),
            LogicalType::Uuid => "UUID".into(),
            LogicalType::Float16 => "FLOAT16".into(),
            LogicalType::Variant { .. } => "VARIANT".into(),
            LogicalType::Geometry { .. } => "GEOMETRY".into(),
            LogicalType::Geography { .. } => "GEOGRAPHY".into(),
            LogicalType::_Unknown { field_id } => format!("UNKNOWN_LOGICAL_TYPE({field_id})"),
        });
    }
    match d.converted_type() {
        ConvertedType::NONE => None,
        ConvertedType::DECIMAL => Some(format!("DECIMAL({},{})", d.type_precision(), d.type_scale())),
        ct => Some(ct.to_string()),
    }
}

/// Parquet's julian day number of 1970-01-01.
const JULIAN_UNIX_EPOCH: i64 = 2_440_588;
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Divide rounding toward -inf (`floor`) or +inf; second value is true when
/// exact.
fn div_round(v: i64, by: i64, ceil: bool) -> (i64, bool) {
    let q = v.div_euclid(by);
    let r = v.rem_euclid(by);
    if r == 0 {
        (q, true)
    } else if ceil {
        (q + 1, false)
    } else {
        (q, false)
    }
}

/// INT96 (nanos of day LE i64, julian day LE i32) → micros since epoch.
pub(crate) fn int96_to_micros(b: &[u8], ceil: bool) -> Option<(i64, bool)> {
    if b.len() != 12 {
        return None;
    }
    let nanos = i64::from_le_bytes(b[0..8].try_into().ok()?);
    let day = i64::from(i32::from_le_bytes(b[8..12].try_into().ok()?));
    let (micros_of_day, exact) = div_round(nanos, 1000, ceil);
    let v = (day - JULIAN_UNIX_EPOCH)
        .checked_mul(MICROS_PER_DAY)?
        .checked_add(micros_of_day)?;
    Some((v, exact))
}

/// Big-endian two's complement → i128 (sign-extension bytes beyond 16 are
/// allowed).
pub(crate) fn be_i128(b: &[u8]) -> Option<i128> {
    if b.is_empty() {
        return None;
    }
    let neg = b[0] & 0x80 != 0;
    let pad = if neg { 0xff } else { 0x00 };
    let mut b = b;
    while b.len() > 16 {
        if b[0] != pad {
            return None;
        }
        b = &b[1..];
    }
    if b.len() == 16 && ((b[0] & 0x80 != 0) != neg) {
        return None;
    }
    let mut buf = [pad; 16];
    buf[16 - b.len()..].copy_from_slice(b);
    Some(i128::from_be_bytes(buf))
}

fn f16_to_f32(bits: u16) -> f32 {
    let sign = if bits & 0x8000 != 0 { -1.0f32 } else { 1.0 };
    let exp = i32::from((bits >> 10) & 0x1f);
    let frac = f32::from(bits & 0x3ff);
    match exp {
        0 => sign * frac * 2f32.powi(-24),
        31 if frac == 0.0 => sign * f32::INFINITY,
        31 => f32::NAN,
        e => sign * (1.0 + frac / 1024.0) * 2f32.powi(e - 15),
    }
}

fn le_i32(b: &[u8]) -> Option<i32> {
    Some(i32::from_le_bytes(b.get(..4)?.try_into().ok()?))
}

fn le_i64(b: &[u8]) -> Option<i64> {
    Some(i64::from_le_bytes(b.get(..8)?.try_into().ok()?))
}

fn int_value(physical: PhysicalType, signed: bool, b: &[u8]) -> Option<Value> {
    Some(match (physical, signed) {
        (PhysicalType::INT32, true) => Value::Int(i64::from(le_i32(b)?)),
        (PhysicalType::INT32, false) => Value::Int(i64::from(le_i32(b)? as u32)),
        (PhysicalType::INT64, true) => Value::Int(le_i64(b)?),
        (PhysicalType::INT64, false) => {
            let u = le_i64(b)? as u64;
            i64::try_from(u).map(Value::Int).unwrap_or(Value::UInt(u))
        }
        _ => return None,
    })
}

/// Decode one statistics bound. `b` is the PLAIN encoding (little-endian for
/// numbers, raw bytes for byte arrays). `is_max` picks the rounding
/// direction. Returns the value and whether no rounding happened.
pub(crate) fn decode_bound(kind: Kind, physical: PhysicalType, b: &[u8], is_max: bool) -> Option<(Value, bool)> {
    use PhysicalType as P;
    let exact = |v: Value| Some((v, true));
    match kind {
        Kind::Bool => exact(Value::Boolean(*b.first()? != 0)),
        Kind::Int { signed } => exact(int_value(physical, signed, b)?),
        Kind::Float32 => {
            let mut f = f32::from_le_bytes(b.get(..4)?.try_into().ok()?);
            if f.is_nan() {
                return None;
            }
            if f == 0.0 {
                f = if is_max { 0.0 } else { -0.0 };
            }
            exact(Value::Float32(f))
        }
        Kind::Float64 => {
            let mut f = f64::from_le_bytes(b.get(..8)?.try_into().ok()?);
            if f.is_nan() {
                return None;
            }
            if f == 0.0 {
                f = if is_max { 0.0 } else { -0.0 };
            }
            exact(Value::Float64(f))
        }
        Kind::Float16 => {
            let bits = u16::from_le_bytes(b.get(..2)?.try_into().ok()?);
            let mut f = f16_to_f32(bits);
            if f.is_nan() {
                return None;
            }
            if f == 0.0 {
                f = if is_max { 0.0 } else { -0.0 };
            }
            exact(Value::Float32(f))
        }
        Kind::Decimal => exact(Value::Decimal(match physical {
            P::INT32 => i128::from(le_i32(b)?),
            P::INT64 => i128::from(le_i64(b)?),
            P::FIXED_LEN_BYTE_ARRAY | P::BYTE_ARRAY => be_i128(b)?,
            _ => return None,
        })),
        Kind::Date => exact(Value::Date(le_i32(b)?)),
        Kind::Time(u) => {
            let (v, ok) = match (u, physical) {
                (Unit::Millis, P::INT32) => (i64::from(le_i32(b)?).checked_mul(1000)?, true),
                (Unit::Micros, P::INT64) => (le_i64(b)?, true),
                (Unit::Nanos, P::INT64) => div_round(le_i64(b)?, 1000, is_max),
                _ => return None,
            };
            Some((Value::Time(v), ok))
        }
        Kind::Timestamp { unit, utc } => {
            if physical != P::INT64 {
                return None;
            }
            let raw = le_i64(b)?;
            let v = match unit {
                Unit::Nanos => return exact(Value::TimestampNanos(raw)),
                Unit::Millis => raw.checked_mul(1000)?,
                Unit::Micros => raw,
            };
            exact(if utc {
                Value::TimestampTz(v)
            } else {
                Value::Timestamp(v)
            })
        }
        Kind::Int96 => {
            let (v, ok) = int96_to_micros(b, is_max)?;
            Some((Value::Timestamp(v), ok))
        }
        Kind::String => exact(Value::String(String::from_utf8(b.to_vec()).ok()?)),
        Kind::Binary => exact(Value::Binary(b.to_vec())),
        Kind::Uuid => exact(Value::Uuid(b.try_into().ok()?)),
        Kind::Opaque => None,
    }
}

/// Total order within one column's values; `None` across incomparable kinds.
pub(crate) fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    use Value::*;
    Some(match (a, b) {
        (Boolean(x), Boolean(y)) => x.cmp(y),
        (Int(x), Int(y)) => x.cmp(y),
        (UInt(x), UInt(y)) => x.cmp(y),
        (Int(x), UInt(y)) => i128::from(*x).cmp(&i128::from(*y)),
        (UInt(x), Int(y)) => i128::from(*x).cmp(&i128::from(*y)),
        (Float32(x), Float32(y)) => x.total_cmp(y),
        (Float64(x), Float64(y)) => x.total_cmp(y),
        (Decimal(x), Decimal(y)) => x.cmp(y),
        (Date(x), Date(y)) => x.cmp(y),
        (Time(x), Time(y)) | (Timestamp(x), Timestamp(y)) | (TimestampTz(x), TimestampTz(y)) => x.cmp(y),
        (TimestampNanos(x), TimestampNanos(y)) => x.cmp(y),
        (String(x), String(y)) => x.as_bytes().cmp(y.as_bytes()),
        (Binary(x), Binary(y)) => x.cmp(y),
        (Uuid(x), Uuid(y)) => x.cmp(y),
        _ => return None,
    })
}

/// Writers known to never truncate column-chunk min/max (see module docs).
pub(crate) fn writer_never_truncates(created_by: Option<&str>) -> bool {
    let Some(cb) = created_by else { return false };
    let cb = cb.trim_start().to_ascii_lowercase();
    cb.starts_with("parquet-mr version") || cb.starts_with("parquet-cpp")
}

/// How min/max of a column may be used, from the file-level context.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ColumnContext {
    pub kind: Kind,
    pub physical: PhysicalType,
    pub sort_order: SortOrder,
    /// `column_orders` union id (1 type, 2 IEEE754, 3 INT96), if any.
    pub column_order: Option<i16>,
    pub never_truncates: bool,
}

impl ColumnContext {
    pub(crate) fn new(d: &ColumnDescriptor, column_order: Option<i16>, never_truncates: bool) -> Self {
        ColumnContext {
            kind: kind(d),
            physical: d.physical_type(),
            sort_order: d.sort_order(),
            column_order,
            never_truncates,
        }
    }

    fn is_float(&self) -> bool {
        matches!(self.kind, Kind::Float16 | Kind::Float32 | Kind::Float64)
    }

    fn byte_physical(&self) -> bool {
        matches!(
            self.physical,
            PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
        )
    }

    /// Bounds are meaningful at all for this column.
    fn bounds_allowed(&self) -> bool {
        if self.kind == Kind::Opaque || (self.sort_order == SortOrder::UNDEFINED && self.kind != Kind::Int96) {
            return false;
        }
        match self.column_order {
            None => self.kind != Kind::Int96,
            Some(1) => self.kind != Kind::Int96,
            Some(2) => self.is_float(),
            Some(3) => self.kind == Kind::Int96,
            Some(_) => false,
        }
    }
}

#[derive(Debug, Clone)]
struct Bound {
    value: Value,
    exact: bool,
}

/// Running aggregate for one column across row groups.
#[derive(Debug)]
pub(crate) struct Agg {
    ctx: ColumnContext,
    value_count: u64,
    column_size: u64,
    null_count: Option<u64>,
    nan_count: Option<u64>,
    min: Option<Bound>,
    max: Option<Bound>,
    /// A row group with values had no usable bound: the file bound is unknown.
    min_unknown: bool,
    max_unknown: bool,
}

impl Agg {
    pub(crate) fn new(ctx: ColumnContext) -> Self {
        Agg {
            ctx,
            value_count: 0,
            column_size: 0,
            null_count: Some(0),
            nan_count: if ctx.is_float() { Some(0) } else { None },
            min: None,
            max: None,
            min_unknown: false,
            max_unknown: false,
        }
    }

    pub(crate) fn add(&mut self, cc: &ColumnChunkMetaData, raw: RawChunkStats) {
        let num_values = u64::try_from(cc.num_values()).unwrap_or(0);
        self.value_count += num_values;
        self.column_size += u64::try_from(cc.compressed_size()).unwrap_or(0);
        let stats = cc.statistics();
        let nulls = stats.and_then(|s| s.null_count_opt());
        self.null_count = self.null_count.zip(nulls).map(|(a, b)| a + b);
        let nans = raw.nan_count.and_then(|n| u64::try_from(n).ok());
        if self.ctx.is_float() {
            self.nan_count = self.nan_count.zip(nans).map(|(a, b)| a + b);
        }

        // Row groups with no non-null (non-NaN) values need no bound.
        let non_null = nulls.map(|n| num_values.saturating_sub(n));
        let non_nan = non_null.zip(nans).map(|(v, n)| v.saturating_sub(n));
        if num_values == 0 || non_null == Some(0) || (self.ctx.is_float() && non_nan == Some(0)) {
            return;
        }
        let Some(stats) = stats else {
            self.min_unknown = true;
            self.max_unknown = true;
            return;
        };

        let usable = self.ctx.bounds_allowed()
            && (!stats.is_min_max_deprecated()
                || if self.ctx.byte_physical() {
                    stats.min_bytes_opt().is_some() && stats.min_bytes_opt() == stats.max_bytes_opt()
                } else {
                    self.ctx.sort_order == SortOrder::SIGNED
                });

        let flag_default = !self.ctx.byte_physical() || self.ctx.never_truncates;
        let min_flag = raw.min_exact.unwrap_or(flag_default);
        let max_flag = raw.max_exact.unwrap_or(flag_default);
        let min = usable
            .then(|| stats.min_bytes_opt())
            .flatten()
            .and_then(|b| self.bound(b, false, min_flag));
        let max = usable
            .then(|| stats.max_bytes_opt())
            .flatten()
            .and_then(|b| self.bound(b, true, max_flag));
        match min {
            Some(b) => merge(&mut self.min, b, Ordering::Less),
            None => self.min_unknown = true,
        }
        match max {
            Some(b) => merge(&mut self.max, b, Ordering::Greater),
            None => self.max_unknown = true,
        }
    }

    fn bound(&self, bytes: &[u8], is_max: bool, flag_exact: bool) -> Option<Bound> {
        let byte_ordered = matches!(self.ctx.kind, Kind::String | Kind::Binary);
        if !flag_exact && !byte_ordered {
            // A cut-off decimal/uuid/float16 is not a bound of anything.
            return None;
        }
        let (value, rounded_exact) = decode_bound(self.ctx.kind, self.ctx.physical, bytes, is_max)?;
        Some(Bound {
            value,
            exact: flag_exact && rounded_exact,
        })
    }

    pub(crate) fn finish(self) -> ColumnStats {
        let min = if self.min_unknown { None } else { self.min };
        let max = if self.max_unknown { None } else { self.max };
        ColumnStats {
            value_count: Some(self.value_count),
            null_count: self.null_count,
            nan_count: self.nan_count,
            min_is_exact: min.as_ref().map(|b| b.exact),
            max_is_exact: max.as_ref().map(|b| b.exact),
            min: min.map(|b| b.value),
            max: max.map(|b| b.value),
            column_size_bytes: Some(self.column_size),
        }
    }
}

/// Keep the bound further in direction `want`; on ties, exact wins.
fn merge(slot: &mut Option<Bound>, new: Bound, want: Ordering) {
    match slot {
        None => *slot = Some(new),
        Some(cur) => match compare(&new.value, &cur.value) {
            Some(o) if o == want => *slot = Some(new),
            Some(Ordering::Equal) => cur.exact |= new.exact,
            Some(_) => {}
            // Mixed variants can't happen within one column; be safe.
            None => *slot = None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_from_bytes() {
        assert_eq!(be_i128(&[0x01, 0x00]), Some(256));
        assert_eq!(be_i128(&[0xff]), Some(-1));
        assert_eq!(be_i128(&[0xff, 0xfe]), Some(-2));
        let mut wide = vec![0xff; 4];
        wide.extend_from_slice(&(-5i128).to_be_bytes());
        assert_eq!(be_i128(&wide), Some(-5));
        let mut bad = vec![0x01];
        bad.extend_from_slice(&[0u8; 16]);
        assert_eq!(be_i128(&bad), None);
        assert_eq!(be_i128(&[]), None);
    }

    #[test]
    fn int96_conversion() {
        // 1970-01-02 00:00:00.000001500 → 86_400_000_001.5 µs.
        let mut b = 1500i64.to_le_bytes().to_vec();
        b.extend_from_slice(&((JULIAN_UNIX_EPOCH + 1) as i32).to_le_bytes());
        assert_eq!(int96_to_micros(&b, false), Some((86_400_000_001, false)));
        assert_eq!(int96_to_micros(&b, true), Some((86_400_000_002, false)));
        let mut e = 0i64.to_le_bytes().to_vec();
        e.extend_from_slice(&(JULIAN_UNIX_EPOCH as i32).to_le_bytes());
        assert_eq!(int96_to_micros(&e, false), Some((0, true)));
    }

    #[test]
    fn float_rules() {
        let k = Kind::Float64;
        let p = PhysicalType::DOUBLE;
        assert_eq!(decode_bound(k, p, &f64::NAN.to_le_bytes(), false), None);
        let (v, _) = decode_bound(k, p, &0.0f64.to_le_bytes(), false).unwrap();
        assert_eq!(v, Value::Float64(-0.0));
        let (v, _) = decode_bound(k, p, &(-0.0f64).to_le_bytes(), true).unwrap();
        assert_eq!(v, Value::Float64(0.0));
        assert_eq!(f16_to_f32(0x3c00), 1.0);
        assert_eq!(f16_to_f32(0xc000), -2.0);
        assert!(f16_to_f32(0x7e00).is_nan());
    }

    #[test]
    fn time_nanos_round_outward() {
        let b = 1_999i64.to_le_bytes();
        let k = Kind::Time(Unit::Nanos);
        assert_eq!(
            decode_bound(k, PhysicalType::INT64, &b, false),
            Some((Value::Time(1), false))
        );
        assert_eq!(
            decode_bound(k, PhysicalType::INT64, &b, true),
            Some((Value::Time(2), false))
        );
    }

    #[test]
    fn unsigned_and_mixed_int_compare() {
        let b = (u64::MAX).to_le_bytes();
        let v = int_value(PhysicalType::INT64, false, &b).unwrap();
        assert_eq!(v, Value::UInt(u64::MAX));
        assert_eq!(compare(&Value::Int(5), &v), Some(Ordering::Less));
        let b = (-1i32).to_le_bytes();
        assert_eq!(
            int_value(PhysicalType::INT32, false, &b),
            Some(Value::Int(u32::MAX as i64))
        );
    }

    #[test]
    fn writers() {
        assert!(writer_never_truncates(Some("parquet-mr version 1.12.3 (build f8dced)")));
        assert!(writer_never_truncates(Some("parquet-cpp-arrow version 15.0.0")));
        assert!(!writer_never_truncates(Some("parquet-rs version 58.4.2")));
        assert!(!writer_never_truncates(Some("DuckDB version v1.1.0")));
        assert!(!writer_never_truncates(None));
    }

    #[test]
    fn column_order_rules() {
        let ctx = |kind, physical, sort_order, column_order| ColumnContext {
            kind,
            physical,
            sort_order,
            column_order,
            never_truncates: false,
        };
        let i96 = |o| ctx(Kind::Int96, PhysicalType::INT96, SortOrder::UNDEFINED, o).bounds_allowed();
        assert!(!i96(None));
        assert!(!i96(Some(1)));
        assert!(i96(Some(3)));
        let f = |o| ctx(Kind::Float64, PhysicalType::DOUBLE, SortOrder::SIGNED, o).bounds_allowed();
        assert!(f(None) && f(Some(1)) && f(Some(2)));
        assert!(!f(Some(3)) && !f(Some(9)));
        let s = ctx(Kind::String, PhysicalType::BYTE_ARRAY, SortOrder::UNSIGNED, Some(2));
        assert!(!s.bounds_allowed());
        let opaque = ctx(Kind::Opaque, PhysicalType::BYTE_ARRAY, SortOrder::UNDEFINED, Some(1));
        assert!(!opaque.bounds_allowed());
    }

    #[test]
    fn merge_prefers_exact_on_ties() {
        let mut s = Some(Bound {
            value: Value::String("abc".into()),
            exact: false,
        });
        merge(
            &mut s,
            Bound {
                value: Value::String("abc".into()),
                exact: true,
            },
            Ordering::Less,
        );
        assert!(s.as_ref().unwrap().exact);
        merge(
            &mut s,
            Bound {
                value: Value::String("abb".into()),
                exact: false,
            },
            Ordering::Less,
        );
        assert_eq!(s.as_ref().unwrap().value, Value::String("abb".into()));
        assert!(!s.unwrap().exact);
    }
}
