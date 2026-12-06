//! DuckDB's view of Parquet columns and DuckLake's add-files type check.
//!
//! [`DuckType::from_footer`] ports `ParquetReader::DeriveLogicalType`
//! (duckdb/duckdb extension/parquet/parquet_reader.cpp, 604c21e): the type
//! DuckDB reads a leaf column as, from its physical type and annotation,
//! with default options (`binary_as_string=false`, `int96_as=timestamp`).
//!
//! [`accepts`] ports `DuckLakeParquetTypeChecker::CheckMatchingType`
//! (duckdb/ducklake src/functions/ducklake_add_data_files.cpp, c4c50e7):
//! which file types `ducklake_add_data_files` lets into a column of a given
//! table type. A Hive file whose column passes this check can be registered
//! as it is; one that fails is type drift and goes to rewrite.

use dlm_model::footer::FooterColumn;
use dlm_model::schema::{DataType, TimeUnit};

/// A DuckDB logical type, as far as the checker distinguishes them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DuckType {
    Null,
    Boolean,
    TinyInt,
    SmallInt,
    Integer,
    BigInt,
    UTinyInt,
    USmallInt,
    UInteger,
    UBigInt,
    Float,
    Double,
    Decimal(u8, u8),
    Varchar,
    Blob,
    Date,
    Time,
    TimeTz,
    Timestamp,
    TimestampMs,
    TimestampSec,
    TimestampNs,
    TimestampTz,
    TimestampTzNs,
    Uuid,
    Interval,
    Json,
    Struct,
    List,
    Map,
    /// Variant, geometry, BSON and other types DuckLake tables here don't use.
    Other(String),
}

impl std::fmt::Display for DuckType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DuckType::Decimal(p, s) => write!(f, "DECIMAL({p},{s})"),
            DuckType::Other(s) => f.write_str(s),
            other => f.write_str(&format!("{other:?}").to_ascii_uppercase()),
        }
    }
}

fn parse_decimal(s: &str) -> Option<(u8, u8)> {
    let inner = s.strip_prefix("DECIMAL(")?.strip_suffix(')')?;
    let (p, sc) = inner.split_once(',')?;
    Some((p.trim().parse().ok()?, sc.trim().parse().ok()?))
}

impl DuckType {
    /// The type DuckDB's Parquet reader gives a leaf column. `logical_type`
    /// is dlm-parquet's rendering: the logical type when the file has one,
    /// else the converted type name.
    pub fn from_footer(c: &FooterColumn) -> DuckType {
        let phys = c.physical_type.as_str();
        if let Some(lt) = c.logical_type.as_deref() {
            // Logical types DeriveLogicalType handles before converted types.
            if lt == "UNKNOWN" {
                return DuckType::Null;
            }
            if lt == "UUID" && phys == "FIXED_LEN_BYTE_ARRAY" {
                return DuckType::Uuid;
            }
            if lt == "FLOAT16" {
                return DuckType::Float;
            }
            if let Some(rest) = lt.strip_prefix("TIMESTAMP(") {
                let utc = rest.ends_with("true)");
                let nanos = rest.starts_with("NANOS");
                return match (utc, nanos) {
                    (true, true) => DuckType::TimestampTzNs,
                    (true, false) => DuckType::TimestampTz,
                    (false, true) => DuckType::TimestampNs,
                    (false, false) => DuckType::Timestamp,
                };
            }
            if let Some(rest) = lt.strip_prefix("TIME(") {
                return if rest.ends_with("true)") {
                    DuckType::TimeTz
                } else {
                    DuckType::Time
                };
            }
            // The converted-type path (writers set both; dlm-parquet renders
            // the logical type, which maps 1:1 here).
            if let Some(rest) = lt.strip_prefix("INT(") {
                let (bits, signed) = rest.trim_end_matches(')').split_once(',').unwrap_or(("32", "true"));
                return match (bits, signed == "true") {
                    ("8", true) => DuckType::TinyInt,
                    ("16", true) => DuckType::SmallInt,
                    ("32", true) => DuckType::Integer,
                    ("64", true) => DuckType::BigInt,
                    ("8", false) => DuckType::UTinyInt,
                    ("16", false) => DuckType::USmallInt,
                    ("32", false) => DuckType::UInteger,
                    ("64", false) => DuckType::UBigInt,
                    _ => DuckType::Other(lt.to_string()),
                };
            }
            if let Some((p, s)) = parse_decimal(lt) {
                return DuckType::Decimal(p, s);
            }
            return match lt {
                "STRING" | "UTF8" | "ENUM" => DuckType::Varchar,
                "DATE" => DuckType::Date,
                "JSON" => DuckType::Json,
                "INT_8" => DuckType::TinyInt,
                "INT_16" => DuckType::SmallInt,
                "INT_32" => DuckType::Integer,
                "INT_64" => DuckType::BigInt,
                "UINT_8" => DuckType::UTinyInt,
                "UINT_16" => DuckType::USmallInt,
                "UINT_32" => DuckType::UInteger,
                "UINT_64" => DuckType::UBigInt,
                "TIMESTAMP_MICROS" | "TIMESTAMP_MILLIS" => DuckType::Timestamp,
                "TIME_MICROS" | "TIME_MILLIS" => DuckType::Time,
                "INTERVAL" => DuckType::Interval,
                other => DuckType::Other(other.to_string()),
            };
        }
        match phys {
            "BOOLEAN" => DuckType::Boolean,
            "INT32" => DuckType::Integer,
            "INT64" => DuckType::BigInt,
            // int96_as = timestamp (the default)
            "INT96" => DuckType::Timestamp,
            "FLOAT" => DuckType::Float,
            "DOUBLE" => DuckType::Double,
            // binary_as_string = false (the default)
            "BYTE_ARRAY" | "FIXED_LEN_BYTE_ARRAY" => DuckType::Blob,
            other => DuckType::Other(other.to_string()),
        }
    }

    /// The DuckLake column type for a neutral type.
    pub fn from_data_type(t: &DataType) -> DuckType {
        match t {
            DataType::Boolean => DuckType::Boolean,
            DataType::Int8 => DuckType::TinyInt,
            DataType::Int16 => DuckType::SmallInt,
            DataType::Int32 => DuckType::Integer,
            DataType::Int64 => DuckType::BigInt,
            DataType::UInt8 => DuckType::UTinyInt,
            DataType::UInt16 => DuckType::USmallInt,
            DataType::UInt32 => DuckType::UInteger,
            DataType::UInt64 => DuckType::UBigInt,
            DataType::Float32 => DuckType::Float,
            DataType::Float64 => DuckType::Double,
            DataType::Decimal { precision, scale } => DuckType::Decimal(*precision, *scale),
            DataType::Date => DuckType::Date,
            DataType::Time => DuckType::Time,
            DataType::Timestamp { unit } => match unit {
                TimeUnit::Millis => DuckType::TimestampMs,
                TimeUnit::Micros => DuckType::Timestamp,
                TimeUnit::Nanos => DuckType::TimestampNs,
            },
            DataType::TimestampTz { unit } => match unit {
                TimeUnit::Nanos => DuckType::TimestampTzNs,
                _ => DuckType::TimestampTz,
            },
            DataType::String => DuckType::Varchar,
            DataType::Binary | DataType::FixedBinary { .. } => DuckType::Blob,
            DataType::Uuid => DuckType::Uuid,
            DataType::Json => DuckType::Json,
            DataType::Interval => DuckType::Interval,
            DataType::Struct { .. } => DuckType::Struct,
            DataType::List { .. } => DuckType::List,
            DataType::Map { .. } => DuckType::Map,
            DataType::Variant => DuckType::Other("VARIANT".into()),
            DataType::Geometry => DuckType::Other("GEOMETRY".into()),
            DataType::Unsupported { name } => DuckType::Other(name.clone()),
        }
    }

    /// The neutral type for a column inferred from footers alone.
    pub fn to_data_type(&self) -> DataType {
        match self {
            DuckType::Boolean => DataType::Boolean,
            DuckType::TinyInt => DataType::Int8,
            DuckType::SmallInt => DataType::Int16,
            DuckType::Integer => DataType::Int32,
            DuckType::BigInt => DataType::Int64,
            DuckType::UTinyInt => DataType::UInt8,
            DuckType::USmallInt => DataType::UInt16,
            DuckType::UInteger => DataType::UInt32,
            DuckType::UBigInt => DataType::UInt64,
            DuckType::Float => DataType::Float32,
            DuckType::Double => DataType::Float64,
            DuckType::Decimal(p, s) => DataType::Decimal {
                precision: *p,
                scale: *s,
            },
            DuckType::Varchar => DataType::String,
            DuckType::Blob => DataType::Binary,
            DuckType::Date => DataType::Date,
            DuckType::Time => DataType::Time,
            DuckType::Timestamp | DuckType::TimestampMs | DuckType::TimestampSec => {
                DataType::Timestamp { unit: TimeUnit::Micros }
            }
            DuckType::TimestampNs => DataType::Timestamp { unit: TimeUnit::Nanos },
            DuckType::TimestampTz => DataType::TimestampTz { unit: TimeUnit::Micros },
            DuckType::TimestampTzNs => DataType::TimestampTz { unit: TimeUnit::Nanos },
            DuckType::Uuid => DataType::Uuid,
            DuckType::Interval => DataType::Interval,
            DuckType::Json => DataType::Json,
            other => DataType::Unsupported {
                name: other.to_string(),
            },
        }
    }
}

/// Would `ducklake_add_data_files` accept a file column of type `source`
/// into a table column of type `target`? `Err` carries the checker's reason.
pub fn accepts(target: &DuckType, source: &DuckType) -> Result<(), String> {
    use DuckType::*;
    let one_of = |types: &[DuckType]| -> Result<(), String> {
        if types.contains(source) {
            Ok(())
        } else {
            let list: Vec<String> = types.iter().map(ToString::to_string).collect();
            let expected = if list.len() > 1 {
                format!("one of {}", list.join(", "))
            } else {
                list.join("")
            };
            Err(format!("Expected {expected}, found type {source}"))
        }
    };
    match target {
        Json => one_of(&[Json]),
        // CheckSignedInteger: each width also takes the narrower signed
        // types and the unsigned type one size down.
        BigInt => one_of(&[BigInt, UInteger, Integer, USmallInt, SmallInt, UTinyInt, TinyInt]),
        Integer => one_of(&[Integer, USmallInt, SmallInt, UTinyInt, TinyInt]),
        SmallInt => one_of(&[SmallInt, UTinyInt, TinyInt]),
        TinyInt => one_of(&[TinyInt]),
        UBigInt => one_of(&[UBigInt, UInteger, USmallInt, UTinyInt]),
        UInteger => one_of(&[UInteger, USmallInt, UTinyInt]),
        USmallInt => one_of(&[USmallInt, UTinyInt]),
        UTinyInt => one_of(&[UTinyInt]),
        Double => one_of(&[Double, Float]),
        Float => one_of(&[Float]),
        Struct | List | Map => {
            if source == target {
                Ok(())
            } else {
                Err(format!("Expected type \"{target}\" but found type \"{source}\""))
            }
        }
        // CheckTimestamp: TIMESTAMP and TIMESTAMP_NS also take _NS.
        Timestamp | TimestampNs => one_of(&[TimestampNs, Timestamp, TimestampMs, TimestampSec]),
        TimestampMs | TimestampSec => one_of(&[Timestamp, TimestampMs, TimestampSec]),
        TimestampTz => one_of(&[TimestampTz, TimestampTzNs]),
        Decimal(tp, ts) => match source {
            Decimal(sp, ss) => {
                if ss > ts || sp > tp {
                    Err(format!(
                        "Incompatible decimal precision/scale - found precision {sp}, scale {ss} - but table is \
                         defined with precision {tp}, scale {ts}"
                    ))
                } else {
                    Ok(())
                }
            }
            other => Err(format!("Expected type \"DECIMAL\" but found type \"{other}\"")),
        },
        // BOOLEAN, VARCHAR, BLOB, DATE, TIME and the rest: exact match.
        other => one_of(std::slice::from_ref(other)),
    }
}

/// The narrowest type both `a` and `b` files fit into, for schemas
/// inferred from footers: `b` when it accepts `a`, `a` when it accepts `b`.
pub fn widen(a: &DuckType, b: &DuckType) -> Option<DuckType> {
    if a == b {
        return Some(a.clone());
    }
    if accepts(b, a).is_ok() {
        return Some(b.clone());
    }
    if accepts(a, b).is_ok() {
        return Some(a.clone());
    }
    // Decimals widen to the larger integer and fractional parts.
    if let (DuckType::Decimal(p1, s1), DuckType::Decimal(p2, s2)) = (a, b) {
        let s = (*s1).max(*s2);
        let int = (p1 - s1).max(p2 - s2);
        if int + s <= 38 {
            return Some(DuckType::Decimal(int + s, s));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use dlm_model::footer::ColumnStats;

    fn col(phys: &str, lt: Option<&str>) -> FooterColumn {
        FooterColumn {
            path: vec!["c".into()],
            field_id: None,
            path_field_ids: vec![None],
            physical_type: phys.into(),
            logical_type: lt.map(str::to_string),
            stats: ColumnStats::default(),
        }
    }

    #[test]
    fn derive_logical_type() {
        assert_eq!(DuckType::from_footer(&col("INT32", None)), DuckType::Integer);
        assert_eq!(
            DuckType::from_footer(&col("INT32", Some("INT(8,true)"))),
            DuckType::TinyInt
        );
        assert_eq!(
            DuckType::from_footer(&col("INT32", Some("INT(32,false)"))),
            DuckType::UInteger
        );
        assert_eq!(DuckType::from_footer(&col("INT96", None)), DuckType::Timestamp);
        assert_eq!(DuckType::from_footer(&col("BYTE_ARRAY", None)), DuckType::Blob);
        assert_eq!(
            DuckType::from_footer(&col("BYTE_ARRAY", Some("STRING"))),
            DuckType::Varchar
        );
        assert_eq!(
            DuckType::from_footer(&col("INT64", Some("TIMESTAMP(MICROS,true)"))),
            DuckType::TimestampTz
        );
        assert_eq!(
            DuckType::from_footer(&col("INT64", Some("TIMESTAMP(NANOS,false)"))),
            DuckType::TimestampNs
        );
        assert_eq!(
            DuckType::from_footer(&col("FIXED_LEN_BYTE_ARRAY", Some("DECIMAL(12,2)"))),
            DuckType::Decimal(12, 2)
        );
    }

    #[test]
    fn checker_rules() {
        use DuckType::*;
        assert!(accepts(&BigInt, &Integer).is_ok());
        assert!(accepts(&BigInt, &UInteger).is_ok());
        assert!(accepts(&Integer, &BigInt).is_err());
        assert!(accepts(&Integer, &UInteger).is_err());
        assert!(accepts(&Varchar, &Integer).is_err());
        assert!(accepts(&Varchar, &Blob).is_err());
        assert!(accepts(&Double, &Float).is_ok());
        assert!(accepts(&Float, &Double).is_err());
        assert!(accepts(&Timestamp, &TimestampNs).is_ok());
        assert!(accepts(&TimestampMs, &TimestampNs).is_err());
        assert!(accepts(&Timestamp, &TimestampTz).is_err());
        assert!(accepts(&Decimal(12, 2), &Decimal(10, 2)).is_ok());
        assert!(accepts(&Decimal(12, 2), &Decimal(12, 3)).is_err());
        assert!(accepts(&Decimal(12, 2), &Integer).is_err());
        assert_eq!(widen(&Integer, &BigInt), Some(BigInt));
        assert_eq!(widen(&Decimal(5, 2), &Decimal(10, 0)), Some(Decimal(12, 2)));
        assert_eq!(widen(&Integer, &Varchar), None);
    }
}
