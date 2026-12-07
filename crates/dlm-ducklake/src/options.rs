//! Catalog-scoped (global) DuckLake options.
//!
//! `CALL ducklake_set_option('lake', key, value)` without a schema or table
//! stores `ducklake_metadata(key, value, scope NULL, scope_id NULL)`:
//! ducklake_metadata_manager.cpp `ConfigOptionScope` / `SetConfigOption`
//! (UPDATE when a row for the key and `scope IS NULL` exists, INSERT
//! otherwise). `ducklake_options('lake')` lists those rows with scope
//! `GLOBAL` (functions/ducklake_options.cpp).
//!
//! The plan's [`catalog_options`](dlm_model::plan::MigrationPlan::catalog_options)
//! are minimum rollback windows (`expire_older_than`, `delete_older_than`):
//! [`apply_catalog_options`] never shortens a longer existing setting. The
//! values are DuckDB interval strings, compared after parsing them as
//! DuckDB's `Interval::FromCString` does (common/types/interval.cpp).

use crate::backend::{CatalogBackend, SqlValue};
use crate::spec::CatalogTable;
use dlm_model::{DlmError, Result};
use std::collections::BTreeMap;

/// Options DuckLake accepts only globally (ducklake_util.cpp
/// `ValidateConfigOptionScope`).
pub const GLOBAL_ONLY_OPTIONS: &[&str] = &["expire_older_than", "delete_older_than"];

/// Whether `key` may only be set globally.
pub fn is_global_only(key: &str) -> bool {
    GLOBAL_ONLY_OPTIONS.contains(&key.to_ascii_lowercase().as_str())
}

/// A DuckDB `interval_t`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Interval {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

const MICROS_PER_SEC: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SEC;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
const DAYS_PER_MONTH: i64 = 30;
const MICROS_PER_MONTH: i64 = DAYS_PER_MONTH * MICROS_PER_DAY;

impl Interval {
    /// Total length with DuckDB's normalisation (`Interval::GetMicro`: a
    /// month is 30 days, a day 24 hours), the order DuckDB compares
    /// intervals in.
    pub fn total_micros(&self) -> i128 {
        self.months as i128 * MICROS_PER_MONTH as i128
            + self.days as i128 * MICROS_PER_DAY as i128
            + self.micros as i128
    }
}

enum Unit {
    Months(i64),
    Days(i64),
    Micros(i64),
}

/// DuckDB date-part names valid in an interval (`TryGetDatePartSpecifier`,
/// lower-cased first; units `FromCString` rejects for intervals are left out).
fn unit(spec: &str) -> Option<Unit> {
    Some(match spec.to_ascii_lowercase().as_str() {
        "millennium" | "mil" | "millenniums" | "millennia" | "mils" | "millenium" => Unit::Months(12_000),
        "century" | "cent" | "centuries" | "c" => Unit::Months(1_200),
        "decade" | "dec" | "decades" | "decs" => Unit::Months(120),
        "year" | "yr" | "y" | "years" | "yrs" => Unit::Months(12),
        "quarter" | "quarters" => Unit::Months(3),
        "month" | "mon" | "months" | "mons" => Unit::Months(1),
        "week" | "weeks" | "w" | "weekofyear" => Unit::Days(7),
        "day" | "days" | "d" | "dayofmonth" => Unit::Days(1),
        "hour" | "hours" | "hr" | "hrs" | "h" => Unit::Micros(MICROS_PER_HOUR),
        "minute" | "minutes" | "min" | "mins" | "m" => Unit::Micros(MICROS_PER_MINUTE),
        "second" | "seconds" | "sec" | "secs" | "s" => Unit::Micros(MICROS_PER_SEC),
        "millisecond" | "milliseconds" | "ms" | "msec" | "msecs" | "msecond" | "mseconds" => Unit::Micros(1_000),
        "microsecond" | "microseconds" | "us" | "usec" | "usecs" | "usecond" | "useconds" => Unit::Micros(1),
        _ => return None,
    })
}

/// Parse a DuckDB interval string such as `14 days`, `1 month 2 hours`,
/// `@ 3 weeks`, `36:00:00`, `90` (seconds) or `2 days ago`. Follows
/// `Interval::FromCString`; fractional parts spill into smaller fields the
/// same way (months to 30-day days, days to micros).
pub fn parse_interval(text: &str) -> std::result::Result<Interval, String> {
    let bad = || format!("'{text}' is not a valid DuckDB interval");
    let b = text.as_bytes();
    let mut pos = 0;
    if b.is_empty() {
        return Err(bad());
    }
    match b[0] {
        b'@' => pos += 1,
        // ISO-8601 "P..." is rejected by FromCString (posix_interval).
        b'P' | b'p' => return Err(bad()),
        _ => {}
    }
    let mut r = Interval::default();
    let mut found_any = false;
    let ws = |c: u8| c == b' ' || c == b'\t' || c == b'\n';
    let ovf = || format!("interval '{text}' is out of range");
    loop {
        while pos < b.len() && ws(b[pos]) {
            pos += 1;
        }
        if pos >= b.len() {
            break;
        }
        let c = b[pos];
        if c == b'a' || c == b'A' {
            // "ago": final specifier, negates everything.
            if !text[pos..].trim_end().eq_ignore_ascii_case("ago") {
                return Err(bad());
            }
            r.months = r.months.checked_neg().ok_or_else(ovf)?;
            r.days = r.days.checked_neg().ok_or_else(ovf)?;
            r.micros = r.micros.checked_neg().ok_or_else(ovf)?;
            break;
        }
        let negative = c == b'-';
        if negative {
            pos += 1;
        } else if !c.is_ascii_digit() {
            return Err(bad());
        }
        let start = pos;
        while pos < b.len() && b[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos < b.len() && b[pos] == b':' {
            // The rest is a time: [-]HH:MM[:SS[.ffffff]] (Time::TryConvertInterval).
            let micros = parse_time(text[start..].trim_end()).ok_or_else(bad)?;
            let micros = if negative { -micros } else { micros };
            r.micros = r.micros.checked_add(micros).ok_or_else(ovf)?;
            found_any = true;
            break;
        }
        if pos == start {
            return Err(bad());
        }
        let mut number: i64 = text[start..pos].parse().map_err(|_| bad())?;
        let mut fraction = 0f64;
        if pos < b.len() && b[pos] == b'.' {
            let fs = pos;
            pos += 1;
            while pos < b.len() && b[pos].is_ascii_digit() {
                pos += 1;
            }
            if pos > fs + 1 {
                fraction = text[fs..pos].parse().map_err(|_| bad())?;
            }
        }
        if negative {
            number = -number;
            fraction = -fraction;
        }
        while pos < b.len() && ws(b[pos]) {
            pos += 1;
        }
        let us = pos;
        while pos < b.len() && b[pos].is_ascii_alphabetic() {
            pos += 1;
        }
        let spec = &text[us..pos];
        if spec.is_empty() {
            // Bare SS[.FFFFFF]: seconds, only as the whole string.
            if found_any || !text[pos..].trim().is_empty() {
                return Err(bad());
            }
            add(&mut r.micros, number, MICROS_PER_SEC, fraction).ok_or_else(ovf)?;
            found_any = true;
            break;
        }
        let mut months = r.months as i64;
        let mut days = r.days as i64;
        match unit(spec).ok_or_else(bad)? {
            // YEAR, DECADE, ...: the fraction rounds into months.
            Unit::Months(m) if m >= 12 => add(&mut months, number, m, fraction).ok_or_else(ovf)?,
            // QUARTER, MONTH: whole months of the fraction, the rest in
            // days (QUARTER, rounded) or whole days then micros (MONTH).
            Unit::Months(m) => {
                add(&mut months, number, m, 0.0).ok_or_else(ovf)?;
                let f = fraction * m as f64;
                months = months.checked_add(f.trunc() as i64).ok_or_else(ovf)?;
                if m == 3 {
                    add(&mut days, 0, DAYS_PER_MONTH, f - f.trunc()).ok_or_else(ovf)?;
                } else {
                    spill_days(&mut days, &mut r.micros, (f - f.trunc()) * DAYS_PER_MONTH as f64).ok_or_else(ovf)?;
                }
            }
            Unit::Days(d) => {
                add(&mut days, number, d, 0.0).ok_or_else(ovf)?;
                spill_days(&mut days, &mut r.micros, fraction * d as f64).ok_or_else(ovf)?;
            }
            Unit::Micros(u) => add(&mut r.micros, number, u, fraction).ok_or_else(ovf)?,
        }
        r.months = i32::try_from(months).map_err(|_| ovf())?;
        r.days = i32::try_from(days).map_err(|_| ovf())?;
        found_any = true;
    }
    if !found_any {
        return Err(bad());
    }
    Ok(r)
}

/// `IntervalTryAddition`: target += input * multiplier + round(fraction * multiplier).
fn add(target: &mut i64, input: i64, multiplier: i64, fraction: f64) -> Option<()> {
    *target = target.checked_add(input.checked_mul(multiplier)?)?;
    if fraction.abs() > 1e-10 {
        *target = target.checked_add((fraction * multiplier as f64).round() as i64)?;
    }
    Some(())
}

/// Whole days of a fractional day count into `days`, the rest (rounded)
/// into `micros`.
fn spill_days(days: &mut i64, micros: &mut i64, frac_days: f64) -> Option<()> {
    *days = days.checked_add(frac_days.trunc() as i64)?;
    add(micros, 0, MICROS_PER_DAY, frac_days - frac_days.trunc())
}

fn parse_time(t: &str) -> Option<i64> {
    let mut parts = t.split(':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let s = parts.next();
    if parts.next().is_some() || !(0..60).contains(&m) {
        return None;
    }
    let mut micros = h.checked_mul(MICROS_PER_HOUR)? + m * MICROS_PER_MINUTE;
    if let Some(s) = s {
        let (sec, frac) = s.split_once('.').unwrap_or((s, ""));
        let sec: i64 = sec.parse().ok()?;
        if !(0..60).contains(&sec) || !frac.bytes().all(|c| c.is_ascii_digit()) {
            return None;
        }
        micros += sec * MICROS_PER_SEC;
        if !frac.is_empty() {
            let digits = &frac[..frac.len().min(6)];
            micros += digits.parse::<i64>().ok()? * 10i64.pow(6 - digits.len() as u32);
        }
    }
    Some(micros)
}

/// What [`apply_catalog_options`] did with one option.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum OptionOutcome {
    /// No global row existed; the plan's value was inserted.
    Inserted { key: String, value: String },
    /// A shorter (or unparseable) existing value was replaced.
    Raised { key: String, from: String, to: String },
    /// The existing value is at least as long and was kept.
    Kept { key: String, existing: String },
}

/// Validate a catalog-scoped option and normalise its key and value.
pub fn normalize_catalog_option(key: &str, value: &str) -> Result<(String, String)> {
    let key = key.to_ascii_lowercase();
    if !is_global_only(&key) {
        return Err(DlmError::Config(format!(
            "catalog option '{key}' is not a global-only DuckLake rollback window ({})",
            GLOBAL_ONLY_OPTIONS.join(", ")
        )));
    }
    let value = value.trim().to_string();
    parse_interval(&value).map_err(|e| DlmError::Config(format!("catalog option {key}: {e}")))?;
    Ok((key, value))
}

/// Upsert the global options in the caller's open transaction (the caller
/// holds the commit lock). Each value is a minimum: an existing longer
/// setting is kept. An existing empty value means "no default expiry"
/// (ducklake_expire_snapshots.cpp is a no-op then), which is longer than
/// any window, so it is kept too.
pub async fn write_catalog_options(
    backend: &mut dyn CatalogBackend,
    options: &BTreeMap<String, String>,
) -> Result<Vec<OptionOutcome>> {
    let table = CatalogTable::Metadata.name();
    let mut out = Vec::new();
    for (key, value) in options {
        let (key, value) = normalize_catalog_option(key, value)?;
        let wanted = parse_interval(&value).expect("validated");
        let rows = backend
            .query(
                &format!("SELECT value FROM {{T:{table}}} WHERE key = $1 AND scope IS NULL"),
                &[SqlValue::Text(key.clone())],
            )
            .await?;
        match rows.first() {
            None => {
                backend
                    .execute(
                        &format!("INSERT INTO {{T:{table}}} (key, value, scope, scope_id) VALUES ($1, $2, NULL, NULL)"),
                        &[SqlValue::Text(key.clone()), SqlValue::Text(value.clone())],
                    )
                    .await?;
                out.push(OptionOutcome::Inserted { key, value });
            }
            Some(row) => {
                let existing = row[0].as_string().unwrap_or_default();
                let keep = existing.trim().is_empty()
                    || parse_interval(existing.trim())
                        .map(|e| e.total_micros() >= wanted.total_micros())
                        .unwrap_or(false);
                if keep {
                    out.push(OptionOutcome::Kept { key, existing });
                } else {
                    backend
                        .execute(
                            &format!("UPDATE {{T:{table}}} SET value = $1 WHERE key = $2 AND scope IS NULL"),
                            &[SqlValue::Text(value.clone()), SqlValue::Text(key.clone())],
                        )
                        .await?;
                    out.push(OptionOutcome::Raised {
                        key,
                        from: existing,
                        to: value,
                    });
                }
            }
        }
    }
    Ok(out)
}

/// Set the plan's global options in their own transaction under the commit
/// lock. Idempotent: rerunning keeps the (now equal) value.
pub async fn apply_catalog_options(
    backend: &mut dyn CatalogBackend,
    options: &BTreeMap<String, String>,
) -> Result<Vec<OptionOutcome>> {
    if options.is_empty() {
        return Ok(Vec::new());
    }
    backend.begin().await?;
    let res = async {
        backend.lock_for_commit().await?;
        write_catalog_options(backend, options).await
    }
    .await;
    match res {
        Ok(out) => {
            backend.commit().await?;
            Ok(out)
        }
        Err(e) => {
            let _ = backend.rollback().await;
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iv(months: i32, days: i32, micros: i64) -> Interval {
        Interval { months, days, micros }
    }

    #[test]
    fn parses_duckdb_interval_forms() {
        assert_eq!(parse_interval("14 days").unwrap(), iv(0, 14, 0));
        assert_eq!(parse_interval("1 day").unwrap(), iv(0, 1, 0));
        assert_eq!(parse_interval("2 weeks").unwrap(), iv(0, 14, 0));
        assert_eq!(parse_interval("1 month").unwrap(), iv(1, 0, 0));
        assert_eq!(parse_interval("1 year 2 months").unwrap(), iv(14, 0, 0));
        assert_eq!(parse_interval("@ 3 Days").unwrap(), iv(0, 3, 0));
        assert_eq!(
            parse_interval("2h30m").unwrap(),
            iv(0, 0, 2 * MICROS_PER_HOUR + 30 * MICROS_PER_MINUTE)
        );
        assert_eq!(parse_interval("36:00:00").unwrap(), iv(0, 0, 36 * MICROS_PER_HOUR));
        assert_eq!(parse_interval("1 day 01:30").unwrap(), iv(0, 1, 90 * MICROS_PER_MINUTE));
        assert_eq!(parse_interval("90").unwrap(), iv(0, 0, 90 * MICROS_PER_SEC));
        assert_eq!(parse_interval("1.5 days").unwrap(), iv(0, 1, 12 * MICROS_PER_HOUR));
        assert_eq!(parse_interval("1.5 months").unwrap(), iv(1, 15, 0));
        assert_eq!(parse_interval("1.5 years").unwrap(), iv(18, 0, 0));
        assert_eq!(parse_interval("1.5 weeks").unwrap(), iv(0, 10, 12 * MICROS_PER_HOUR));
        assert_eq!(parse_interval("2 days ago").unwrap(), iv(0, -2, 0));
        assert_eq!(parse_interval("-3 hours").unwrap(), iv(0, 0, -3 * MICROS_PER_HOUR));
        assert_eq!(parse_interval("500 ms").unwrap(), iv(0, 0, 500_000));
        for bad in ["", "days", "14 fortnights", "P1D", "1 day 5", "1 day agoo", "1 dow"] {
            assert!(parse_interval(bad).is_err(), "{bad:?} should not parse");
        }
    }

    #[test]
    fn compares_like_duckdb() {
        let len = |s: &str| parse_interval(s).unwrap().total_micros();
        assert!(len("1 month") > len("14 days"));
        assert_eq!(len("1 month"), len("30 days"));
        assert_eq!(len("2 weeks"), len("14 days"));
        assert!(len("336:00:01") > len("14 days"));
        assert!(len("2 days ago") < len("1 second"));
    }

    #[test]
    fn only_global_rollback_windows() {
        assert!(normalize_catalog_option("EXPIRE_OLDER_THAN", " 14 days ").is_ok());
        assert_eq!(
            normalize_catalog_option("expire_older_than", " 14 days ").unwrap().1,
            "14 days"
        );
        assert!(normalize_catalog_option("auto_compact", "true").is_err());
        assert!(normalize_catalog_option("expire_older_than", "soon").is_err());
    }
}
