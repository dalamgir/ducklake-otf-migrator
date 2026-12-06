//! Delta partition values and `add.stats` JSON to typed [`Value`]s.
//!
//! Partition values follow the protocol's "Partition Value Serialization" as
//! kernel implements it (`PrimitiveType::parse_scalar`,
//! `transform_spec.rs parse_partition_value_raw`): an empty string is the empty
//! string/bytes for string/binary and NULL otherwise; a missing or null map
//! entry is NULL; `timestamp` values without an offset are wall-clock times in
//! the writer's zone (`LoadOptions::partition_time_zone`).
//!
//! Stats follow delta2ducklake `delta/stats.py`: keys are physical names
//! (`physical_name or name`), nested structs are nested objects, dates are
//! `YYYY-MM-DD`, timestamps ISO-8601 with an offset (millisecond precision, so
//! bounds are not exact), strings are prefix-truncated.

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone};
use chrono_tz::Tz;
use dlm_model::footer::{ColumnStats, FileStats};
use dlm_model::schema::{DataType, Field};
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use serde_json::Value as Json;

pub fn parse_time_zone(name: &str) -> Result<Tz> {
    if name.eq_ignore_ascii_case("utc") || name == "Z" {
        return Ok(Tz::UTC);
    }
    name.parse::<Tz>()
        .map_err(|e| DlmError::Config(format!("partition_time_zone '{name}': {e}")))
}

fn epoch_days(d: NaiveDate) -> i32 {
    (d - NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()).num_days() as i32
}

fn naive_micros(t: NaiveDateTime) -> i64 {
    t.and_utc().timestamp_micros()
}

fn parse_naive_ts(raw: &str) -> Option<NaiveDateTime> {
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%d",
    ] {
        if let Ok(t) = NaiveDateTime::parse_from_str(raw, fmt) {
            return Some(t);
        }
        if fmt == "%Y-%m-%d"
            && let Ok(d) = NaiveDate::parse_from_str(raw, fmt)
        {
            return d.and_hms_opt(0, 0, 0);
        }
    }
    None
}

/// An instant: ISO-8601 with an offset, or an offset-less wall-clock time in `tz`.
fn parse_instant(raw: &str, tz: &Tz) -> Option<i64> {
    if let Ok(t) = DateTime::parse_from_str(raw, "%+") {
        return Some(t.timestamp_micros());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%.f%z",
        "%Y-%m-%d %H:%M:%S%.f%#z",
    ] {
        if let Ok(t) = DateTime::parse_from_str(raw, fmt) {
            return Some(t.timestamp_micros());
        }
    }
    if let Some(stripped) = raw.strip_suffix('Z').or_else(|| raw.strip_suffix(" UTC")) {
        return parse_naive_ts(stripped).map(naive_micros);
    }
    let naive = parse_naive_ts(raw)?;
    // Ambiguous wall-clock times (DST fall-back) take the earlier instant;
    // nonexistent ones (spring-forward gap) are rejected.
    tz.from_local_datetime(&naive).earliest().map(|t| t.timestamp_micros())
}

/// Parse decimal text into an unscaled integer at `scale`. Rejects values
/// that need rounding.
pub fn parse_decimal(raw: &str, scale: u8) -> Option<i128> {
    let raw = raw.trim();
    let (neg, digits) = match raw.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, raw.strip_prefix('+').unwrap_or(raw)),
    };
    let (mantissa, exp) = match digits.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (digits, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    if !int.chars().chain(frac.chars()).all(|c| c.is_ascii_digit()) {
        return None;
    }
    let mut all: String = format!("{int}{frac}");
    // value = all * 10^(exp - frac.len()); we want value * 10^scale
    let shift = exp - frac.len() as i32 + scale as i32;
    if shift >= 0 {
        all.extend(std::iter::repeat_n('0', shift as usize));
    } else {
        let cut = (-shift) as usize;
        if cut > all.len() {
            if all.chars().any(|c| c != '0') {
                return None;
            }
            all = "0".into();
        } else {
            let (keep, dropped) = all.split_at(all.len() - cut);
            if dropped.chars().any(|c| c != '0') {
                return None;
            }
            all = keep.to_string();
        }
    }
    let all = all.trim_start_matches('0');
    let v: i128 = if all.is_empty() { 0 } else { all.parse().ok()? };
    Some(if neg { -v } else { v })
}

/// A Delta partition value (from `add.partitionValues`) typed by its column.
pub fn partition_value(raw: Option<&str>, ty: &DataType, tz: &Tz) -> Result<Value> {
    let Some(raw) = raw else { return Ok(Value::Null) };
    let bad = || DlmError::InvalidSource(format!("partition value '{raw}' is not a valid {ty:?}"));
    if raw.is_empty() {
        return Ok(match ty {
            DataType::String => Value::String(String::new()),
            DataType::Binary => Value::Binary(vec![]),
            _ => Value::Null,
        });
    }
    Ok(match ty {
        DataType::String => Value::String(raw.to_string()),
        DataType::Binary => Value::Binary(raw.as_bytes().to_vec()),
        DataType::Boolean => match raw.to_ascii_lowercase().as_str() {
            "true" => Value::Boolean(true),
            "false" => Value::Boolean(false),
            _ => return Err(bad()),
        },
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Value::Int(raw.trim().parse().map_err(|_| bad())?)
        }
        DataType::Float32 => Value::Float32(raw.trim().parse().map_err(|_| bad())?),
        DataType::Float64 => Value::Float64(raw.trim().parse().map_err(|_| bad())?),
        DataType::Decimal { scale, .. } => Value::Decimal(parse_decimal(raw, *scale).ok_or_else(bad)?),
        DataType::Date => Value::Date(epoch_days(
            NaiveDate::parse_from_str(raw.trim(), "%Y-%m-%d").map_err(|_| bad())?,
        )),
        DataType::Timestamp { .. } => Value::Timestamp(naive_micros(parse_naive_ts(raw.trim()).ok_or_else(bad)?)),
        DataType::TimestampTz { .. } => Value::TimestampTz(parse_instant(raw.trim(), tz).ok_or_else(bad)?),
        other => {
            return Err(DlmError::Unsupported(format!(
                "partition column of type {other:?} (value '{raw}')"
            )));
        }
    })
}

/// Spark's JSON writer can emit bare `NaN` / `Infinity` / `-Infinity` tokens,
/// which serde_json rejects. Quote them (outside strings) and retry.
pub fn parse_lenient_json(s: &str) -> Option<Json> {
    if let Ok(v) = serde_json::from_str(s) {
        return Some(v);
    }
    let mut out = String::with_capacity(s.len() + 16);
    let mut in_str = false;
    let mut esc = false;
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let c = b[i] as char;
        if in_str {
            out.push(c);
            if esc {
                esc = false;
            } else if c == '\\' {
                esc = true;
            } else if c == '"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        if c == '"' {
            in_str = true;
            out.push(c);
            i += 1;
            continue;
        }
        let rest = &s[i..];
        let mut matched = false;
        for tok in ["-Infinity", "Infinity", "NaN"] {
            if rest.starts_with(tok) {
                out.push('"');
                out.push_str(tok);
                out.push('"');
                i += tok.len();
                matched = true;
                break;
            }
        }
        if !matched {
            // Push the whole UTF-8 char.
            let ch = rest.chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    serde_json::from_str(&out).ok()
}

/// Parsed `add.stats`.
#[derive(Debug, Clone, Default)]
pub struct ParsedStats {
    pub num_records: Option<u64>,
    pub tight_bounds: Option<bool>,
    pub stats: FileStats,
}

/// Parse an `add.stats` JSON string against the table schema. Keys are
/// physical names (`Field::physical`), as delta2ducklake IMPLEMENTATION.md
/// "column mapping" found.
pub fn parse_stats(json: &str, fields: &[Field]) -> Option<ParsedStats> {
    let v = parse_lenient_json(json)?;
    let mut out = ParsedStats {
        num_records: v.get("numRecords").and_then(Json::as_u64),
        tight_bounds: v.get("tightBounds").and_then(Json::as_bool),
        stats: FileStats::default(),
    };
    let loose = out.tight_bounds == Some(false);
    walk_stats(
        fields,
        v.get("minValues"),
        v.get("maxValues"),
        v.get("nullCount"),
        loose,
        &mut out.stats,
    );
    Some(out)
}

fn walk_stats(
    fields: &[Field],
    min: Option<&Json>,
    max: Option<&Json>,
    nulls: Option<&Json>,
    loose: bool,
    out: &mut FileStats,
) {
    for f in fields {
        let key = f.physical();
        let (mn, mx, nc) = (
            min.and_then(|m| m.get(key)),
            max.and_then(|m| m.get(key)),
            nulls.and_then(|m| m.get(key)),
        );
        match &f.ty {
            DataType::Struct { fields: children } => walk_stats(children, mn, mx, nc, loose, out),
            DataType::List { .. } | DataType::Map { .. } => {
                // Delta keeps only a null count for nested collections.
                if let Some(n) = nc.and_then(Json::as_u64) {
                    out.columns.entry(f.id).or_default().null_count = Some(n);
                }
            }
            ty => {
                let (min_v, min_exact) = mn.map(|j| stat_value(j, ty, false)).unwrap_or((None, None));
                let (max_v, max_exact) = mx.map(|j| stat_value(j, ty, true)).unwrap_or((None, None));
                let null_count = nc.and_then(Json::as_u64);
                if min_v.is_none() && max_v.is_none() && null_count.is_none() {
                    continue;
                }
                let exact = |e: Option<bool>| if loose { Some(false) } else { e };
                out.columns.insert(
                    f.id,
                    ColumnStats {
                        value_count: None,
                        null_count,
                        nan_count: None,
                        min_is_exact: min_v.as_ref().and(exact(min_exact)),
                        max_is_exact: max_v.as_ref().and(exact(max_exact)),
                        min: min_v,
                        max: max_v,
                        column_size_bytes: None,
                    },
                );
            }
        }
    }
}

/// Delta string stats are truncated to `delta.dataSkippingStringPrefixLength`
/// (32 by default) characters.
const STRING_PREFIX: usize = 32;

/// One stats bound. Returns (value, exactness) where exactness is `None`
/// when the bound is exact as far as the protocol says.
fn stat_value(j: &Json, ty: &DataType, _is_max: bool) -> (Option<Value>, Option<bool>) {
    let as_f64 = |j: &Json| -> Option<f64> {
        j.as_f64().or_else(|| match j.as_str()? {
            "NaN" => Some(f64::NAN),
            "Infinity" => Some(f64::INFINITY),
            "-Infinity" => Some(f64::NEG_INFINITY),
            s => s.parse().ok(),
        })
    };
    match ty {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => (j.as_i64().map(Value::Int), None),
        DataType::Float32 => match as_f64(j) {
            Some(f) if f.is_nan() => (None, None),
            Some(f) => (Some(Value::Float32(f as f32)), None),
            None => (None, None),
        },
        DataType::Float64 => match as_f64(j) {
            Some(f) if f.is_nan() => (None, None),
            Some(f) => (Some(Value::Float64(f)), None),
            None => (None, None),
        },
        DataType::Decimal { scale, .. } => {
            let text = match j {
                Json::Number(n) => n.to_string(),
                Json::String(s) => s.clone(),
                _ => return (None, None),
            };
            // Without serde_json's arbitrary_precision, numbers past f64's
            // ~15 significant digits may already be rounded: drop the bound.
            let sig = text.chars().filter(|c| c.is_ascii_digit()).count();
            if matches!(j, Json::Number(_)) && sig > 15 {
                return (None, None);
            }
            (parse_decimal(&text, *scale).map(Value::Decimal), None)
        }
        DataType::Date => (
            j.as_str()
                .and_then(|s| NaiveDate::parse_from_str(s, "%Y-%m-%d").ok())
                .map(|d| Value::Date(epoch_days(d))),
            None,
        ),
        // Delta writes timestamp stats at millisecond precision: the min is
        // floored and the max may be below the true max.
        DataType::TimestampTz { .. } => (
            j.as_str()
                .and_then(|s| parse_instant(s, &Tz::UTC))
                .map(Value::TimestampTz),
            Some(false),
        ),
        DataType::Timestamp { .. } => (
            j.as_str()
                .and_then(|s| parse_naive_ts(s.trim_end_matches('Z')))
                .map(|t| Value::Timestamp(naive_micros(t))),
            Some(false),
        ),
        DataType::String => match j.as_str() {
            Some(s) => {
                let truncated = s.chars().count() >= STRING_PREFIX;
                (Some(Value::String(s.to_string())), truncated.then_some(false))
            }
            None => (None, None),
        },
        _ => (None, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dlm_model::schema::{FieldId, TimeUnit};

    #[test]
    fn decimals() {
        assert_eq!(parse_decimal("123.45", 2), Some(12345));
        assert_eq!(parse_decimal("-1.5", 3), Some(-1500));
        assert_eq!(parse_decimal("1.25", 1), None);
        assert_eq!(parse_decimal("1.20", 1), Some(12));
        assert_eq!(parse_decimal("1E+2", 0), Some(100));
        assert_eq!(parse_decimal("0", 4), Some(0));
    }

    #[test]
    fn partition_values() {
        let utc = Tz::UTC;
        let la: Tz = "America/Los_Angeles".parse().unwrap();
        let tz = DataType::TimestampTz { unit: TimeUnit::Micros };
        assert_eq!(
            partition_value(Some("2024-01-15 12:30:45"), &tz, &la).unwrap(),
            Value::TimestampTz(1705350645000000)
        );
        assert_eq!(
            partition_value(Some("2024-01-15T20:30:45.000000Z"), &tz, &la).unwrap(),
            Value::TimestampTz(1705350645000000)
        );
        assert_eq!(
            partition_value(
                Some("2024-01-15 12:30:45"),
                &DataType::Timestamp { unit: TimeUnit::Micros },
                &la
            )
            .unwrap(),
            Value::Timestamp(1705321845000000)
        );
        assert_eq!(partition_value(None, &DataType::Int32, &utc).unwrap(), Value::Null);
        assert_eq!(partition_value(Some(""), &DataType::Int32, &utc).unwrap(), Value::Null);
        assert_eq!(
            partition_value(Some(""), &DataType::String, &utc).unwrap(),
            Value::String(String::new())
        );
        assert_eq!(
            partition_value(Some("1970-01-02"), &DataType::Date, &utc).unwrap(),
            Value::Date(1)
        );
        assert_eq!(
            partition_value(Some("12.30"), &DataType::Decimal { precision: 5, scale: 2 }, &utc).unwrap(),
            Value::Decimal(1230)
        );
        assert!(partition_value(Some("x"), &DataType::Int64, &utc).is_err());
    }

    #[test]
    fn stats_with_nan_and_nested() {
        let fields = vec![
            Field {
                physical_name: Some("col-x".into()),
                ..Field::new(1, "x", DataType::Float64, true)
            },
            Field::new(
                2,
                "s",
                DataType::Struct {
                    fields: vec![Field::new(3, "y", DataType::Int32, true)],
                },
                true,
            ),
        ];
        let p = parse_stats(
            r#"{"numRecords":3,"minValues":{"col-x":NaN,"s":{"y":1}},"maxValues":{"col-x":2.5,"s":{"y":9}},"nullCount":{"col-x":0,"s":{"y":1}}}"#,
            &fields,
        )
        .unwrap();
        assert_eq!(p.num_records, Some(3));
        let x = &p.stats.columns[&FieldId(1)];
        assert_eq!(x.min, None);
        assert_eq!(x.max, Some(Value::Float64(2.5)));
        let y = &p.stats.columns[&FieldId(3)];
        assert_eq!(
            (y.min.clone(), y.max.clone(), y.null_count),
            (Some(Value::Int(1)), Some(Value::Int(9)), Some(1))
        );
    }
}
