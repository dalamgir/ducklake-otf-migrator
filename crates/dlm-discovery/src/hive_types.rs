//! Hive column types and partition values.
//!
//! Glue and HMS describe columns as Hive type strings (`bigint`,
//! `decimal(12,2)`, `array<struct<a:int,b:string>>`) and partition values as
//! plain strings. This module turns both into the neutral model: a
//! [`DataType`] per column and a typed [`Value`] per partition value, with
//! Hive's `__HIVE_DEFAULT_PARTITION__` as `Null`.
//!
//! Type names follow Hive's `serde/src/java/.../typeinfo/TypeInfoUtils.java`
//! parser (case-insensitive names, `<...>` parameters, `name:type` struct
//! fields) and Spark's DDL spellings that Unity Catalog returns
//! (`timestamp_ntz`, `integer`, `long`, `short`, `byte`).

use chrono::{NaiveDate, NaiveDateTime};
use dlm_model::schema::{DataType, Field, TimeUnit};
use dlm_model::value::Value;
use serde::{Deserialize, Serialize};

/// Hive's name for the partition holding NULL (`hive.exec.default.partition.name`).
pub const HIVE_DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// A column as a catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HiveColumn {
    pub name: String,
    /// Hive type string, e.g. `decimal(12,2)`.
    #[serde(rename = "type")]
    pub ty: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

impl HiveColumn {
    pub fn new(name: impl Into<String>, ty: impl Into<String>) -> Self {
        HiveColumn {
            name: name.into(),
            ty: ty.into(),
            comment: None,
        }
    }
}

/// Parse a Hive type string. Unknown or unsupported names (uniontype, void)
/// become `DataType::Unsupported` so the reader reports a blocker instead of
/// failing. Nested children get id 0; the reader allocates ids.
pub fn parse_hive_type(s: &str) -> DataType {
    let mut p = TypeParser {
        s: s.as_bytes(),
        src: s,
        pos: 0,
    };
    match p.parse_type() {
        Some(t) if p.at_end() => t,
        _ => DataType::Unsupported {
            name: s.trim().to_string(),
        },
    }
}

struct TypeParser<'a> {
    s: &'a [u8],
    src: &'a str,
    pos: usize,
}

impl TypeParser<'_> {
    fn skip_ws(&mut self) {
        while self.pos < self.s.len() && self.s[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }
    fn at_end(&mut self) -> bool {
        self.skip_ws();
        self.pos == self.s.len()
    }
    fn eat(&mut self, c: u8) -> bool {
        self.skip_ws();
        if self.pos < self.s.len() && self.s[self.pos] == c {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn ident(&mut self) -> Option<&str> {
        self.skip_ws();
        let start = self.pos;
        // Struct field names may be backquoted.
        if self.pos < self.s.len() && self.s[self.pos] == b'`' {
            self.pos += 1;
            let inner = self.pos;
            while self.pos < self.s.len() && self.s[self.pos] != b'`' {
                self.pos += 1;
            }
            let id = &self.src[inner..self.pos];
            self.pos += 1;
            return Some(id);
        }
        while self.pos < self.s.len() && (self.s[self.pos].is_ascii_alphanumeric() || self.s[self.pos] == b'_') {
            self.pos += 1;
        }
        (self.pos > start).then(|| &self.src[start..self.pos])
    }
    fn number(&mut self) -> Option<u32> {
        self.skip_ws();
        let start = self.pos;
        while self.pos < self.s.len() && self.s[self.pos].is_ascii_digit() {
            self.pos += 1;
        }
        self.src[start..self.pos].parse().ok()
    }
    /// `(n)` or `(n, m)` after a type name.
    fn params(&mut self) -> Option<Vec<u32>> {
        if !self.eat(b'(') {
            return Some(vec![]);
        }
        let mut out = vec![self.number()?];
        while self.eat(b',') {
            out.push(self.number()?);
        }
        self.eat(b')').then_some(out)
    }
    fn parse_type(&mut self) -> Option<DataType> {
        let name = self.ident()?.to_ascii_lowercase();
        let t = match name.as_str() {
            "tinyint" | "byte" => DataType::Int8,
            "smallint" | "short" => DataType::Int16,
            "int" | "integer" => DataType::Int32,
            "bigint" | "long" => DataType::Int64,
            "float" | "real" => DataType::Float32,
            "double" => {
                // `double precision`
                let save = self.pos;
                if self.ident().map(|w| w.eq_ignore_ascii_case("precision")) != Some(true) {
                    self.pos = save;
                }
                DataType::Float64
            }
            "boolean" | "bool" => DataType::Boolean,
            "string" => DataType::String,
            "varchar" | "char" | "character" => {
                self.params()?;
                DataType::String
            }
            "binary" => DataType::Binary,
            "date" => DataType::Date,
            "timestamp" => {
                // `timestamp with local time zone` (Hive 3) is an instant.
                let save = self.pos;
                if self.ident().map(|w| w.eq_ignore_ascii_case("with")) == Some(true) {
                    for _ in 0..3 {
                        self.ident()?;
                    }
                    DataType::TimestampTz { unit: TimeUnit::Micros }
                } else {
                    self.pos = save;
                    DataType::Timestamp { unit: TimeUnit::Micros }
                }
            }
            "timestamp_ntz" => DataType::Timestamp { unit: TimeUnit::Micros },
            "timestamp_ltz" | "timestamplocaltz" => DataType::TimestampTz { unit: TimeUnit::Micros },
            "decimal" | "numeric" | "dec" => {
                let p = self.params()?;
                let (precision, scale) = match p.as_slice() {
                    [] => (10, 0),
                    [p] => (*p, 0),
                    [p, s] => (*p, *s),
                    _ => return None,
                };
                if precision == 0 || precision > 38 || scale > precision {
                    return Some(DataType::Unsupported {
                        name: format!("decimal({precision},{scale})"),
                    });
                }
                DataType::Decimal {
                    precision: precision as u8,
                    scale: scale as u8,
                }
            }
            "interval_year_month" | "interval_day_time" | "interval" => DataType::Interval,
            "array" => {
                if !self.eat(b'<') {
                    return None;
                }
                let el = self.parse_type()?;
                if !self.eat(b'>') {
                    return None;
                }
                DataType::List {
                    element: Box::new(Field::new(0, "element", el, true)),
                }
            }
            "map" => {
                if !self.eat(b'<') {
                    return None;
                }
                let k = self.parse_type()?;
                if !self.eat(b',') {
                    return None;
                }
                let v = self.parse_type()?;
                if !self.eat(b'>') {
                    return None;
                }
                DataType::Map {
                    key: Box::new(Field::new(0, "key", k, false)),
                    value: Box::new(Field::new(0, "value", v, true)),
                }
            }
            "struct" => {
                if !self.eat(b'<') {
                    return None;
                }
                let mut fields = vec![];
                if !self.eat(b'>') {
                    loop {
                        let n = self.ident()?.to_string();
                        if !self.eat(b':') {
                            return None;
                        }
                        let t = self.parse_type()?;
                        // Hive lowercases struct field names (StructTypeInfo).
                        fields.push(Field::new(0, n.to_ascii_lowercase(), t, true));
                        // Spark DDL allows `COMMENT '...'` after a field: not
                        // in catalog type strings, so not handled.
                        if self.eat(b',') {
                            continue;
                        }
                        if self.eat(b'>') {
                            break;
                        }
                        return None;
                    }
                }
                DataType::Struct { fields }
            }
            other => {
                // uniontype<...>, void, unknown names: skip any <...> body.
                if self.eat(b'<') {
                    let mut depth = 1;
                    while self.pos < self.s.len() && depth > 0 {
                        match self.s[self.pos] {
                            b'<' => depth += 1,
                            b'>' => depth -= 1,
                            _ => {}
                        }
                        self.pos += 1;
                    }
                } else {
                    self.params()?;
                }
                DataType::Unsupported {
                    name: other.to_string(),
                }
            }
        };
        Some(t)
    }
}

/// Type a Hive partition value string by its partition key's Hive type.
/// `__HIVE_DEFAULT_PARTITION__` is `Null`. Errors name what failed.
pub fn typed_partition_value(raw: &str, hive_type: &str) -> Result<Value, String> {
    typed_value(raw, &parse_hive_type(hive_type))
}

/// Type a partition value string by a parsed type.
pub fn typed_value(raw: &str, ty: &DataType) -> Result<Value, String> {
    if raw == HIVE_DEFAULT_PARTITION {
        return Ok(Value::Null);
    }
    let bad = |what: &str| format!("partition value '{raw}' is not a valid {what}");
    let t = raw.trim();
    Ok(match ty {
        DataType::String => Value::String(raw.to_string()),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            let v: i64 = t.parse().map_err(|_| bad("integer"))?;
            let (lo, hi) = match ty {
                DataType::Int8 => (i8::MIN as i64, i8::MAX as i64),
                DataType::Int16 => (i16::MIN as i64, i16::MAX as i64),
                DataType::Int32 => (i32::MIN as i64, i32::MAX as i64),
                _ => (i64::MIN, i64::MAX),
            };
            if v < lo || v > hi {
                return Err(bad("integer of the column's width"));
            }
            Value::Int(v)
        }
        DataType::Boolean => match t.to_ascii_lowercase().as_str() {
            "true" => Value::Boolean(true),
            "false" => Value::Boolean(false),
            _ => return Err(bad("boolean")),
        },
        DataType::Float32 => Value::Float32(t.parse().map_err(|_| bad("float"))?),
        DataType::Float64 => Value::Float64(t.parse().map_err(|_| bad("double"))?),
        DataType::Decimal { precision, scale } => {
            Value::Decimal(parse_decimal(t, *precision, *scale).ok_or_else(|| bad("decimal"))?)
        }
        DataType::Date => Value::Date(parse_date(t).ok_or_else(|| bad("date (yyyy-mm-dd)"))?),
        DataType::Timestamp { .. } => Value::Timestamp(parse_timestamp(t).ok_or_else(|| bad("timestamp"))?),
        DataType::TimestampTz { .. } => Value::TimestampTz(parse_timestamp(t).ok_or_else(|| bad("timestamp"))?),
        other => return Err(format!("partition column type {other:?} is not supported")),
    })
}

/// Days since 1970-01-01 for `yyyy-mm-dd`.
pub fn parse_date(s: &str) -> Option<i32> {
    let d = NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
    i32::try_from((d - epoch).num_days()).ok()
}

/// Microseconds since the epoch for `yyyy-mm-dd[ hh:mm:ss[.f]]` (no zone).
pub fn parse_timestamp(s: &str) -> Option<i64> {
    let s = s.replace('T', " ");
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"] {
        if let Ok(t) = NaiveDateTime::parse_from_str(&s, fmt) {
            return Some(t.and_utc().timestamp_micros());
        }
    }
    parse_date(&s).map(|d| d as i64 * 86_400_000_000)
}

/// Unscaled decimal value. More fractional digits than `scale` are refused
/// rather than rounded: the value would not round-trip.
pub fn parse_decimal(s: &str, precision: u8, scale: u8) -> Option<i128> {
    let (neg, digits) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    if !int.bytes().all(|b| b.is_ascii_digit()) || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let frac_trim = frac.trim_end_matches('0');
    if frac_trim.len() > scale as usize {
        return None;
    }
    let mut v: i128 = 0;
    for b in int.bytes() {
        v = v.checked_mul(10)?.checked_add((b - b'0') as i128)?;
    }
    for i in 0..scale as usize {
        let d = frac.as_bytes().get(i).map(|b| (b - b'0') as i128).unwrap_or(0);
        v = v.checked_mul(10)?.checked_add(d)?;
    }
    if v >= 10i128.pow(precision as u32) {
        return None;
    }
    Some(if neg { -v } else { v })
}

/// Infer a partition key type from its values when no catalog says (catalog-
/// less tables): integers become `bigint`, ISO dates `date`, anything else
/// `string`. Mirrors the spirit of DuckDB's `hive_types_autocast`.
pub fn infer_partition_type<'a>(values: impl IntoIterator<Item = &'a str>) -> &'static str {
    let vals: Vec<&str> = values.into_iter().filter(|v| *v != HIVE_DEFAULT_PARTITION).collect();
    if vals.is_empty() {
        return "string";
    }
    if vals.iter().all(|v| !v.is_empty() && v.parse::<i64>().is_ok()) {
        return "bigint";
    }
    if vals.iter().all(|v| v.len() == 10 && parse_date(v).is_some()) {
        return "date";
    }
    "string"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn primitive_and_nested_types() {
        assert_eq!(parse_hive_type("BIGINT"), DataType::Int64);
        assert_eq!(parse_hive_type("varchar(20)"), DataType::String);
        assert_eq!(parse_hive_type("char(3)"), DataType::String);
        assert_eq!(
            parse_hive_type("decimal(12, 2)"),
            DataType::Decimal {
                precision: 12,
                scale: 2
            }
        );
        assert_eq!(
            parse_hive_type("decimal"),
            DataType::Decimal {
                precision: 10,
                scale: 0
            }
        );
        assert_eq!(
            parse_hive_type("timestamp"),
            DataType::Timestamp { unit: TimeUnit::Micros }
        );
        assert_eq!(
            parse_hive_type("timestamp with local time zone"),
            DataType::TimestampTz { unit: TimeUnit::Micros }
        );
        let t = parse_hive_type("array<struct<A:int,b:map<string,array<double>>>>");
        let DataType::List { element } = t else { panic!() };
        let DataType::Struct { fields } = &element.ty else {
            panic!()
        };
        assert_eq!(fields[0].name, "a");
        assert_eq!(fields[0].ty, DataType::Int32);
        let DataType::Map { key, value } = &fields[1].ty else {
            panic!()
        };
        assert_eq!(key.ty, DataType::String);
        assert!(matches!(value.ty, DataType::List { .. }));
        assert!(matches!(
            parse_hive_type("uniontype<int,string>"),
            DataType::Unsupported { .. }
        ));
        assert!(matches!(parse_hive_type("array<int"), DataType::Unsupported { .. }));
    }

    #[test]
    fn partition_values() {
        assert_eq!(typed_partition_value(HIVE_DEFAULT_PARTITION, "int"), Ok(Value::Null));
        assert_eq!(typed_partition_value("42", "int"), Ok(Value::Int(42)));
        assert!(typed_partition_value("300", "tinyint").is_err());
        assert_eq!(typed_partition_value("1970-01-02", "date"), Ok(Value::Date(1)));
        assert_eq!(
            typed_partition_value("1970-01-01 00:00:01.5", "timestamp"),
            Ok(Value::Timestamp(1_500_000))
        );
        assert_eq!(typed_partition_value("-1.5", "decimal(5,2)"), Ok(Value::Decimal(-150)));
        assert!(typed_partition_value("1.234", "decimal(5,2)").is_err());
        assert!(typed_partition_value("12345", "decimal(5,2)").is_err());
        assert_eq!(typed_partition_value("a:b", "string"), Ok(Value::String("a:b".into())));
        assert_eq!(typed_partition_value("TRUE", "boolean"), Ok(Value::Boolean(true)));
        assert!(typed_partition_value("x", "int").is_err());
    }

    #[test]
    fn inference() {
        assert_eq!(infer_partition_type(["1", "2", HIVE_DEFAULT_PARTITION]), "bigint");
        assert_eq!(infer_partition_type(["2024-01-01"]), "date");
        assert_eq!(infer_partition_type(["2024-01-01", "x"]), "string");
    }
}
