//! Value encodings: typed [`Value`]s to DuckLake's VARCHAR stats, partition
//! value and default strings, and back.
//!
//! DuckLake stores min/max bounds, partition values and defaults as the text
//! DuckDB prints for the value (`Value::ToString`) and reads them back with a
//! VARCHAR -> type cast (`ducklake_stats.cpp` TryCastStatsBound). The rules
//! that matter:
//!
//! * numerics, temporals and booleans are compared as typed values, so their
//!   bounds are always exact (`RequiresValueComparison`, EffectiveMinIsExact);
//! * TIMESTAMPTZ bounds need an explicit UTC offset (`StatsBoundsRequireOffset`);
//! * a bound with a NUL byte is stored as NULL (`DuckLakeUtil::StatsToString`);
//! * BLOB has no min/max stats (`DuckLakeColumnStats::ToStats` returns none).
//!
//! Aggregation across files (table column stats) compares typed values, never
//! strings (delta2ducklake IMPLEMENTATION.md, "Stats aggregation").

use dlm_model::schema::{DataType, TimeUnit};
use dlm_model::value::Value;
use std::cmp::Ordering;

const MICROS_PER_SEC: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SEC;

/// Days since 1970-01-01 to (year, month, day), proleptic Gregorian
/// (H. Hinnant's civil_from_days).
pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// (year, month, day) to days since 1970-01-01.
pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = m as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// DuckDB's date text: `YYYY-MM-DD`, with ` (BC)` for years before 1.
pub fn format_date(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    if y <= 0 {
        format!("{:04}-{m:02}-{d:02} (BC)", 1 - y)
    } else {
        format!("{y:04}-{m:02}-{d:02}")
    }
}

/// `HH:MM:SS[.ffffff]` (up to 9 fraction digits for nanoseconds).
fn format_time_of_day(sub_units: i64, units_per_sec: i64) -> String {
    let secs = sub_units / units_per_sec;
    let frac = sub_units % units_per_sec;
    let (h, mi, s) = (secs / 3600, (secs / 60) % 60, secs % 60);
    if frac == 0 {
        format!("{h:02}:{mi:02}:{s:02}")
    } else {
        // DuckDB trims trailing zeros of the fraction (TimeToStringCast
        // FormatMicros): `12:00:00.5`, not `12:00:00.500000`.
        let digits = if units_per_sec == 1_000_000_000 { 9 } else { 6 };
        let frac = format!("{frac:0digits$}");
        format!("{h:02}:{mi:02}:{s:02}.{}", frac.trim_end_matches('0'))
    }
}

/// Timestamp text for `units` since the epoch at `units_per_sec` resolution.
pub fn format_timestamp(units: i64, units_per_sec: i64) -> String {
    let units_per_day = 86_400 * units_per_sec;
    let days = units.div_euclid(units_per_day);
    let rem = units.rem_euclid(units_per_day);
    let date = format_date(days);
    let time = format_time_of_day(rem, units_per_sec);
    match date.strip_suffix(" (BC)") {
        Some(d) => format!("{d} {time} (BC)"),
        None => format!("{date} {time}"),
    }
}

fn format_decimal(unscaled: i128, scale: u8) -> String {
    if scale == 0 {
        return unscaled.to_string();
    }
    let neg = unscaled < 0;
    let abs = unscaled.unsigned_abs();
    let p = 10u128.pow(scale as u32);
    let s = format!(
        "{}{}.{:0width$}",
        if neg { "-" } else { "" },
        abs / p,
        abs % p,
        width = scale as usize
    );
    s
}

fn format_uuid(b: &[u8; 16]) -> String {
    uuid::Uuid::from_bytes(*b).hyphenated().to_string()
}

fn format_f64(f: f64) -> Option<String> {
    if f.is_nan() {
        None
    } else if f.is_infinite() {
        Some(if f > 0.0 { "inf".into() } else { "-inf".into() })
    } else {
        Some(format!("{f:?}"))
    }
}

fn format_f32(f: f32) -> Option<String> {
    if f.is_nan() {
        None
    } else if f.is_infinite() {
        Some(if f > 0.0 { "inf".into() } else { "-inf".into() })
    } else {
        Some(format!("{f:?}"))
    }
}

/// Render a value of column type `ty` as DuckDB prints it, for stats bounds,
/// defaults and identity partition values. `None` when the value has no
/// DuckLake text form (NaN, NUL bytes, BLOB, nested, or a value/type
/// mismatch the writer doesn't convert).
pub fn render_value(v: &Value, ty: &DataType) -> Option<String> {
    use DataType as T;
    match (v, ty) {
        (Value::Null, _) => None,
        (Value::Boolean(b), T::Boolean) => Some(if *b { "true".into() } else { "false".into() }),
        (Value::Int(i), T::Int8 | T::Int16 | T::Int32 | T::Int64 | T::UInt8 | T::UInt16 | T::UInt32 | T::UInt64) => {
            Some(i.to_string())
        }
        (Value::UInt(u), T::UInt64 | T::UInt32 | T::UInt16 | T::UInt8 | T::Int64) => Some(u.to_string()),
        (Value::Float32(f), T::Float32) => format_f32(*f),
        (Value::Float32(f), T::Float64) => format_f64(*f as f64),
        (Value::Float64(f), T::Float64) => format_f64(*f),
        (Value::Float64(f), T::Float32) => format_f32(*f as f32),
        (Value::Int(i), T::Float32 | T::Float64) => Some(format!("{:?}", *i as f64)),
        (Value::Decimal(d), T::Decimal { scale, .. }) => Some(format_decimal(*d, *scale)),
        (Value::Int(i), T::Decimal { scale, .. }) => Some(format_decimal(*i as i128, *scale)),
        (Value::Date(d), T::Date) => Some(format_date(*d as i64)),
        (Value::Int(d), T::Date) => Some(format_date(*d)),
        (Value::Time(t), T::Time) | (Value::Int(t), T::Time) => {
            if (0..MICROS_PER_DAY).contains(t) {
                Some(format_time_of_day(*t, MICROS_PER_SEC))
            } else {
                None
            }
        }
        (Value::Timestamp(t), T::Timestamp { unit }) | (Value::Int(t), T::Timestamp { unit }) => Some(match unit {
            TimeUnit::Nanos => format_timestamp(t.checked_mul(1000)?, 1_000_000_000),
            _ => format_timestamp(*t, MICROS_PER_SEC),
        }),
        (Value::TimestampNanos(t), T::Timestamp { .. }) => Some(format_timestamp(*t, 1_000_000_000)),
        (Value::TimestampTz(t), T::TimestampTz { unit }) | (Value::Int(t), T::TimestampTz { unit }) => {
            Some(match unit {
                TimeUnit::Nanos => format!("{}+00", format_timestamp(t.checked_mul(1000)?, 1_000_000_000)),
                _ => format!("{}+00", format_timestamp(*t, MICROS_PER_SEC)),
            })
        }
        (Value::TimestampNanos(t), T::TimestampTz { .. }) => {
            Some(format!("{}+00", format_timestamp(*t, 1_000_000_000)))
        }
        (Value::String(s), T::String | T::Json) => {
            if s.contains('\0') {
                None
            } else {
                Some(s.clone())
            }
        }
        (Value::Uuid(b), T::Uuid) => Some(format_uuid(b)),
        (Value::String(s), T::Uuid) => uuid::Uuid::parse_str(s).ok().map(|u| u.hyphenated().to_string()),
        _ => None,
    }
}

/// Whether DuckLake compares bounds of this type as typed values, which also
/// makes them always exact (`RequiresValueComparison`).
pub fn requires_value_comparison(ty: &DataType) -> bool {
    use DataType as T;
    matches!(
        ty,
        T::Boolean
            | T::Int8
            | T::Int16
            | T::Int32
            | T::Int64
            | T::UInt8
            | T::UInt16
            | T::UInt32
            | T::UInt64
            | T::Float32
            | T::Float64
            | T::Decimal { .. }
            | T::Date
            | T::Time
            | T::Timestamp { .. }
            | T::TimestampTz { .. }
            | T::Interval
    )
}

/// Whether the writer records min/max stats for this type at all.
pub fn has_bounds(ty: &DataType) -> bool {
    use DataType as T;
    requires_value_comparison(ty) && !matches!(ty, T::Interval) || matches!(ty, T::String | T::Uuid | T::Json)
}

/// Normalise a value to the canonical variant for column type `ty`, so
/// values from different sources compare correctly.
pub fn normalize(v: &Value, ty: &DataType) -> Option<Value> {
    use DataType as T;
    if f_is_nan(v) {
        return None;
    }
    Some(match (v, ty) {
        (Value::Null, _) => return None,
        (Value::Float32(f), T::Float32 | T::Float64) => Value::Float64(*f as f64),
        (Value::Float64(f), T::Float32 | T::Float64) => Value::Float64(*f),
        (Value::Int(i), T::Float32 | T::Float64) => Value::Float64(*i as f64),
        (Value::Int(i), T::Decimal { .. }) => Value::Decimal(*i as i128),
        (Value::Int(d), T::Date) => Value::Date(i32::try_from(*d).ok()?),
        (Value::Int(t), T::Time) => Value::Time(*t),
        (Value::Int(t), T::Timestamp { .. }) => Value::Timestamp(*t),
        (Value::Int(t), T::TimestampTz { .. }) => Value::TimestampTz(*t),
        (Value::TimestampNanos(t), T::Timestamp { unit: TimeUnit::Nanos }) => Value::TimestampNanos(*t),
        (Value::TimestampNanos(t), T::Timestamp { .. }) => Value::Timestamp(t.div_euclid(1000)),
        (Value::TimestampNanos(t), T::TimestampTz { unit: TimeUnit::Nanos }) => Value::TimestampNanos(*t),
        (Value::TimestampNanos(t), T::TimestampTz { .. }) => Value::TimestampTz(t.div_euclid(1000)),
        (Value::Timestamp(t), T::Timestamp { unit: TimeUnit::Nanos })
        | (Value::TimestampTz(t), T::TimestampTz { unit: TimeUnit::Nanos }) => {
            Value::TimestampNanos(t.checked_mul(1000)?)
        }
        (Value::UInt(u), _) if *u <= i64::MAX as u64 && !matches!(ty, T::UInt64) => Value::Int(*u as i64),
        (Value::Int(i), T::UInt64) if *i >= 0 => Value::UInt(*i as u64),
        (other, _) => other.clone(),
    })
}

fn f_is_nan(v: &Value) -> bool {
    match v {
        Value::Float32(f) => f.is_nan(),
        Value::Float64(f) => f.is_nan(),
        _ => false,
    }
}

/// Order two normalised values of the same column. `None` when they are not
/// comparable (different variants).
pub fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    use Value::*;
    match (a, b) {
        (Boolean(x), Boolean(y)) => Some(x.cmp(y)),
        (Int(x), Int(y)) => Some(x.cmp(y)),
        (UInt(x), UInt(y)) => Some(x.cmp(y)),
        (Float64(x), Float64(y)) => x.partial_cmp(y),
        (Float32(x), Float32(y)) => x.partial_cmp(y),
        (Decimal(x), Decimal(y)) => Some(x.cmp(y)),
        (Date(x), Date(y)) => Some(x.cmp(y)),
        (Time(x), Time(y)) | (Timestamp(x), Timestamp(y)) | (TimestampTz(x), TimestampTz(y)) => Some(x.cmp(y)),
        (TimestampNanos(x), TimestampNanos(y)) => Some(x.cmp(y)),
        // Strings compare bytewise, as DuckDB compares VARCHAR bounds.
        (String(x), String(y)) => Some(x.as_bytes().cmp(y.as_bytes())),
        (Uuid(x), Uuid(y)) => Some(x.cmp(y)),
        (Binary(x), Binary(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// Parse a stored DuckLake bound back into a normalised value of type `ty`.
/// `None` when it can't be parsed (the bound is then treated as unknown).
pub fn parse_value(s: &str, ty: &DataType) -> Option<Value> {
    use DataType as T;
    let s = s.trim();
    match ty {
        T::Boolean => match s.to_ascii_lowercase().as_str() {
            "true" | "t" | "1" => Some(Value::Boolean(true)),
            "false" | "f" | "0" => Some(Value::Boolean(false)),
            _ => None,
        },
        T::Int8 | T::Int16 | T::Int32 | T::Int64 | T::UInt8 | T::UInt16 | T::UInt32 => s.parse().ok().map(Value::Int),
        T::UInt64 => s.parse().ok().map(Value::UInt),
        T::Float32 | T::Float64 => match s.to_ascii_lowercase().as_str() {
            "inf" | "infinity" | "+inf" => Some(Value::Float64(f64::INFINITY)),
            "-inf" | "-infinity" => Some(Value::Float64(f64::NEG_INFINITY)),
            "nan" => None,
            _ => s.parse().ok().map(Value::Float64),
        },
        T::Decimal { scale, .. } => parse_decimal(s, *scale).map(Value::Decimal),
        T::Date => parse_date(s).and_then(|d| i32::try_from(d).ok()).map(Value::Date),
        T::Time => parse_time(s, MICROS_PER_SEC).map(Value::Time),
        T::Timestamp { unit } => {
            let ups = if *unit == TimeUnit::Nanos {
                1_000_000_000
            } else {
                MICROS_PER_SEC
            };
            let (t, _) = parse_timestamp(s, ups)?;
            Some(if *unit == TimeUnit::Nanos {
                Value::TimestampNanos(t)
            } else {
                Value::Timestamp(t)
            })
        }
        T::TimestampTz { unit } => {
            let ups = if *unit == TimeUnit::Nanos {
                1_000_000_000
            } else {
                MICROS_PER_SEC
            };
            let (t, has_offset) = parse_timestamp(s, ups)?;
            if !has_offset {
                return None;
            }
            Some(if *unit == TimeUnit::Nanos {
                Value::TimestampNanos(t)
            } else {
                Value::TimestampTz(t)
            })
        }
        T::String | T::Json => Some(Value::String(s.to_string())),
        T::Uuid => uuid::Uuid::parse_str(s).ok().map(|u| Value::Uuid(*u.as_bytes())),
        _ => None,
    }
}

fn parse_decimal(s: &str, scale: u8) -> Option<i128> {
    let (neg, body) = match s.strip_prefix('-') {
        Some(b) => (true, b),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_part, frac_part) = body.split_once('.').unwrap_or((body, ""));
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    let mut frac = frac_part.to_string();
    if frac.len() > scale as usize {
        frac.truncate(scale as usize);
    }
    while frac.len() < scale as usize {
        frac.push('0');
    }
    let digits = format!("{int_part}{frac}");
    let v: i128 = if digits.is_empty() { 0 } else { digits.parse().ok()? };
    Some(if neg { -v } else { v })
}

/// `YYYY-MM-DD[ (BC)]` to days.
pub fn parse_date(s: &str) -> Option<i64> {
    let (s, bc) = match s.strip_suffix("(BC)") {
        Some(rest) => (rest.trim_end(), true),
        None => (s, false),
    };
    let neg = s.starts_with('-');
    let body = if neg { &s[1..] } else { s };
    let mut parts = body.splitn(3, '-');
    let y: i64 = parts.next()?.parse().ok()?;
    let m: u32 = parts.next()?.parse().ok()?;
    let d: u32 = parts.next()?.parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let y = if neg { -y } else { y };
    let y = if bc { 1 - y } else { y };
    Some(days_from_civil(y, m, d))
}

fn parse_time(s: &str, units_per_sec: i64) -> Option<i64> {
    let (hms, frac) = s.split_once('.').unwrap_or((s, ""));
    let mut p = hms.split(':');
    let h: i64 = p.next()?.parse().ok()?;
    let mi: i64 = p.next()?.parse().ok()?;
    let sec: i64 = p.next().unwrap_or("0").parse().ok()?;
    let digits = if units_per_sec == 1_000_000_000 { 9 } else { 6 };
    let mut f: String = frac.chars().take_while(|c| c.is_ascii_digit()).collect();
    f.truncate(digits);
    while f.len() < digits {
        f.push('0');
    }
    let fv: i64 = f.parse().ok()?;
    Some(((h * 60 + mi) * 60 + sec) * units_per_sec + fv)
}

/// Parse `YYYY-MM-DD[ T]HH:MM:SS[.fff][(+|-)HH[:MM]|Z]` to units since the
/// epoch (UTC when an offset is present). Returns whether an offset was
/// present.
pub fn parse_timestamp(s: &str, units_per_sec: i64) -> Option<(i64, bool)> {
    let s = s.trim();
    let (s, bc) = match s.strip_suffix("(BC)") {
        Some(rest) => (rest.trim_end(), true),
        None => (s, false),
    };
    let sep = s.find([' ', 'T'])?;
    let date_part = &s[..sep];
    let rest = &s[sep + 1..];
    let days = parse_date(&format!("{date_part}{}", if bc { " (BC)" } else { "" }))?;
    // Split the offset off the time.
    let (time_part, offset_secs, has_offset) = if let Some(t) = rest.strip_suffix('Z') {
        (t, 0i64, true)
    } else if let Some(pos) = rest.rfind(['+', '-']) {
        let (t, off) = rest.split_at(pos);
        let sign = if off.starts_with('-') { -1 } else { 1 };
        let off = &off[1..];
        let (oh, om) = match off.split_once(':') {
            Some((h, m)) => (h.parse::<i64>().ok()?, m.parse::<i64>().ok()?),
            None if off.len() == 4 => (off[..2].parse().ok()?, off[2..].parse().ok()?),
            None => (off.parse().ok()?, 0),
        };
        (t, sign * (oh * 3600 + om * 60), true)
    } else {
        (rest, 0, false)
    };
    let tod = parse_time(time_part, units_per_sec)?;
    let units = days
        .checked_mul(86_400 * units_per_sec)?
        .checked_add(tod)?
        .checked_sub(offset_secs * units_per_sec)?;
    Some((units, has_offset))
}

/// Text for a TIMESTAMPTZ catalog column (`snapshot_time`): UTC with `+00`.
pub fn snapshot_time_text(micros: i64) -> String {
    format!("{}+00", format_timestamp(micros, MICROS_PER_SEC))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_round_trip() {
        for d in [-800_000i64, -719_528, -1, 0, 1, 19_723, 2_932_896] {
            assert_eq!(parse_date(&format_date(d)), Some(d), "{d} {}", format_date(d));
        }
        assert_eq!(format_date(19_723), "2024-01-01");
        assert_eq!(format_date(-719_163), "0001-12-31 (BC)");
        assert_eq!(format_date(-719_162), "0001-01-01");
    }

    #[test]
    fn renders_like_duckdb() {
        let ts = DataType::Timestamp { unit: TimeUnit::Micros };
        let tz = DataType::TimestampTz { unit: TimeUnit::Micros };
        assert_eq!(
            render_value(&Value::Timestamp(1_704_067_200_000_000), &ts).unwrap(),
            "2024-01-01 00:00:00"
        );
        assert_eq!(
            render_value(&Value::TimestampTz(1_704_067_200_000_001), &tz).unwrap(),
            "2024-01-01 00:00:00.000001+00"
        );
        assert_eq!(
            render_value(
                &Value::Decimal(-12345),
                &DataType::Decimal {
                    precision: 10,
                    scale: 2
                }
            )
            .unwrap(),
            "-123.45"
        );
        assert_eq!(
            render_value(
                &Value::Decimal(5),
                &DataType::Decimal {
                    precision: 10,
                    scale: 3
                }
            )
            .unwrap(),
            "0.005"
        );
        assert_eq!(render_value(&Value::Float64(1.5), &DataType::Float64).unwrap(), "1.5");
        assert_eq!(render_value(&Value::Float64(f64::NAN), &DataType::Float64), None);
        assert_eq!(render_value(&Value::Boolean(true), &DataType::Boolean).unwrap(), "true");
        assert_eq!(render_value(&Value::String("a\0b".into()), &DataType::String), None);
        assert_eq!(render_value(&Value::Binary(vec![1]), &DataType::Binary), None);
        assert_eq!(
            render_value(&Value::Time(3_723_000_001), &DataType::Time).unwrap(),
            "01:02:03.000001"
        );
    }

    #[test]
    fn parses_back() {
        let tz = DataType::TimestampTz { unit: TimeUnit::Micros };
        for t in [0i64, 1_704_067_200_000_001, -1, -62_135_596_800_000_000] {
            let s = render_value(&Value::TimestampTz(t), &tz).unwrap();
            assert_eq!(parse_value(&s, &tz), Some(Value::TimestampTz(t)), "{s}");
        }
        assert_eq!(
            parse_value("2024-01-01 01:00:00+01", &tz),
            Some(Value::TimestampTz(1_704_067_200_000_000))
        );
        // TIMESTAMPTZ bounds without an offset are unknown.
        assert_eq!(parse_value("2024-01-01 01:00:00", &tz), None);
        let dec = DataType::Decimal {
            precision: 10,
            scale: 2,
        };
        assert_eq!(parse_value("-123.45", &dec), Some(Value::Decimal(-12345)));
        assert_eq!(parse_value("7", &dec), Some(Value::Decimal(700)));
    }

    #[test]
    fn compares_typed_not_textual() {
        let a = normalize(&Value::Int(9), &DataType::Int64).unwrap();
        let b = normalize(&Value::Int(10), &DataType::Int64).unwrap();
        assert_eq!(compare(&a, &b), Some(Ordering::Less));
        // As strings "9" > "10"; typed comparison must win.
        assert!("9" > "10");
    }
}
