//! Pure SQL generation for the rewrite. Nothing here runs DuckDB, so every
//! statement the executor sends can be unit-tested and shown in a dry run.
//!
//! Statement shapes follow the DuckLake extension at v2.0-cyanoptera:
//! * `CALL <lake>.set_commit_message(author, message, extra_info => ...)`:
//!   ducklake_default_functions.cpp (`set_commit_message` macro) over
//!   functions/ducklake_set_commit_message.cpp; the values land in
//!   `ducklake_snapshot_changes.author/commit_message/commit_extra_info`
//!   (storage/ducklake_metadata_manager.cpp).
//! * `ALTER TABLE ... SET PARTITIONED BY (col, year(col), bucket(n, col))`:
//!   storage/ducklake_table_entry.cpp GetPartitionField accepts identity
//!   column refs, year/month/day/hour (+ epoch_* on 1.1) and bucket(n, col).
//! * `CALL <lake>.set_option(option, value, schema => s, table_name => t)`:
//!   refused for tables created in the same transaction ("Settings cannot be
//!   set for transaction-local tables"), so options get their own transaction.
//! * Type names: common/ducklake_types.cpp DUCKLAKE_TYPES (+ json, variant,
//!   geometry). Fixed-length binary has no DuckLake type and becomes BLOB.

use crate::batch::{Batch, BatchScope};
use crate::source::{RelationKind, SourceFile, SourceRelation};
use dlm_model::plan::{PlannedColumn, TablePlan};
use dlm_model::schema::{DataType, Field, TimeUnit};
use dlm_model::table::Transform;
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use std::collections::{BTreeMap, BTreeSet};

/// Alias the rewrite attaches the DuckLake catalog under.
pub const LAKE: &str = "__dlm_rw";
/// Column name `read_*` reports the source file under (joined to the
/// partition `VALUES` list).
pub const FILE_COL: &str = "__dlm_file";
/// Alias of the source row in projections and `column_exprs`.
pub const SRC: &str = "__s";
const PART: &str = "__p";

pub fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

pub fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// DuckDB takes local paths, not `file://` URLs.
pub fn duckdb_path(p: &str) -> String {
    p.strip_prefix("file://")
        .map(str::to_string)
        .unwrap_or_else(|| p.to_string())
}

/// `ATTACH 'ducklake:<catalog>' AS __dlm_rw (DATA_PATH ..., METADATA_SCHEMA ...)`.
/// `catalog` may carry the `ducklake:` prefix or not.
pub fn attach_sql(catalog: &str, data_path: &str, metadata_schema: Option<&str>) -> String {
    let c = catalog.trim();
    let c = c.strip_prefix("ducklake:").unwrap_or(c);
    let mut data = duckdb_path(data_path);
    if !data.ends_with('/') {
        data.push('/');
    }
    let mut opts = vec![format!("DATA_PATH {}", sql_str(&data))];
    if let Some(s) = metadata_schema {
        opts.push(format!("METADATA_SCHEMA {}", sql_str(s)));
    }
    format!(
        "ATTACH {} AS {LAKE} ({});",
        sql_str(&format!("ducklake:{c}")),
        opts.join(", ")
    )
}

/// The DuckDB type for a planned column type.
pub fn duckdb_type(ty: &DataType) -> Result<String> {
    use DataType::*;
    let unit = |u: &TimeUnit, ms: &str, us: &str, ns: &str| match u {
        TimeUnit::Millis => ms.to_string(),
        TimeUnit::Micros => us.to_string(),
        TimeUnit::Nanos => ns.to_string(),
    };
    Ok(match ty {
        Boolean => "BOOLEAN".into(),
        Int8 => "TINYINT".into(),
        Int16 => "SMALLINT".into(),
        Int32 => "INTEGER".into(),
        Int64 => "BIGINT".into(),
        UInt8 => "UTINYINT".into(),
        UInt16 => "USMALLINT".into(),
        UInt32 => "UINTEGER".into(),
        UInt64 => "UBIGINT".into(),
        Float32 => "FLOAT".into(),
        Float64 => "DOUBLE".into(),
        Decimal { precision, scale } => {
            if *precision == 0 || *precision > 38 || scale > precision {
                return Err(DlmError::Unsupported(format!("DECIMAL({precision},{scale})")));
            }
            format!("DECIMAL({precision},{scale})")
        }
        Date => "DATE".into(),
        Time => "TIME".into(),
        Timestamp { unit: u } => unit(u, "TIMESTAMP_MS", "TIMESTAMP", "TIMESTAMP_NS"),
        // DuckLake has timestamptz and timestamptz_ns; millis widen to micros.
        TimestampTz { unit: u } => unit(u, "TIMESTAMPTZ", "TIMESTAMPTZ", "TIMESTAMPTZ_NS"),
        String => "VARCHAR".into(),
        Binary | FixedBinary { .. } => "BLOB".into(),
        Uuid => "UUID".into(),
        Json => "JSON".into(),
        Variant => "VARIANT".into(),
        Geometry => "GEOMETRY".into(),
        Interval => "INTERVAL".into(),
        Struct { fields } => {
            if fields.is_empty() {
                return Err(DlmError::Unsupported("empty STRUCT".into()));
            }
            let parts: Result<Vec<std::string::String>> = fields
                .iter()
                .map(|f| Ok(format!("{} {}", quote_ident(&f.name), duckdb_type(&f.ty)?)))
                .collect();
            format!("STRUCT({})", parts?.join(", "))
        }
        List { element } => format!("{}[]", duckdb_type(&element.ty)?),
        Map { key, value } => format!("MAP({}, {})", duckdb_type(&key.ty)?, duckdb_type(&value.ty)?),
        Unsupported { name } => {
            return Err(DlmError::Unsupported(format!(
                "type {name} has no DuckLake equivalent; the rewrite can't store it either"
            )));
        }
    })
}

/// Planned columns carry children separately; rebuild the nested type from
/// them so struct field names and order come from the plan.
pub fn planned_type(c: &PlannedColumn) -> DataType {
    fn field(c: &PlannedColumn) -> Field {
        Field::new(c.column_id, c.name.clone(), planned_type(c), c.nullable)
    }
    match &c.ty {
        DataType::Struct { .. } if !c.children.is_empty() => DataType::Struct {
            fields: c.children.iter().map(field).collect(),
        },
        DataType::List { .. } if c.children.len() == 1 => DataType::List {
            element: Box::new(field(&c.children[0])),
        },
        DataType::Map { .. } if c.children.len() == 2 => DataType::Map {
            key: Box::new(field(&c.children[0])),
            value: Box::new(field(&c.children[1])),
        },
        other => other.clone(),
    }
}

pub fn column_type(c: &PlannedColumn) -> Result<String> {
    duckdb_type(&planned_type(c)).map_err(|e| match e {
        DlmError::Unsupported(m) => DlmError::Unsupported(format!("column {}: {m}", c.name)),
        e => e,
    })
}

pub fn table_ref(table: &TablePlan) -> String {
    format!(
        "{LAKE}.{}.{}",
        quote_ident(&table.target_schema),
        quote_ident(&table.target_table)
    )
}

/// Render a typed value as a DuckDB expression of exactly `ty`.
pub fn value_literal(v: &Value, ty: &DataType) -> Result<String> {
    let t = duckdb_type(ty)?;
    let cast = |e: String| format!("CAST({e} AS {t})");
    Ok(match v {
        Value::Null => cast("NULL".into()),
        Value::Boolean(b) => cast(b.to_string()),
        Value::Int(i) => match ty {
            DataType::Date => cast(format!("DATE '1970-01-01' + {i}")),
            DataType::Decimal { scale, .. } => cast(decimal_text(*i as i128, *scale)),
            _ => cast(i.to_string()),
        },
        Value::UInt(u) => cast(u.to_string()),
        Value::Float32(f) => cast(sql_str(&float_text(*f as f64, f.is_nan()))),
        Value::Float64(f) => cast(sql_str(&float_text(*f, f.is_nan()))),
        Value::Decimal(d) => {
            let scale = match ty {
                DataType::Decimal { scale, .. } => *scale,
                _ => 0,
            };
            cast(decimal_text(*d, scale))
        }
        Value::Date(d) => cast(format!("DATE '1970-01-01' + {d}")),
        Value::Time(us) => cast(format!("TIME '00:00:00' + INTERVAL ({us}) MICROSECOND")),
        // make_timestamp(BIGINT micros) is zone-free; the session runs in UTC
        // so the TIMESTAMPTZ cast keeps the instant.
        Value::Timestamp(us) | Value::TimestampTz(us) => cast(format!("make_timestamp({us}::BIGINT)")),
        Value::TimestampNanos(ns) => cast(format!("make_timestamp_ns({ns}::BIGINT)")),
        Value::String(s) => cast(sql_str(s)),
        Value::Binary(b) => cast(format!("from_hex({})", sql_str(&hex(b)))),
        Value::Uuid(u) => cast(sql_str(&uuid::Uuid::from_bytes(*u).to_string())),
    })
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn float_text(f: f64, nan: bool) -> String {
    if nan {
        "NaN".into()
    } else if f.is_infinite() {
        if f > 0.0 { "Infinity".into() } else { "-Infinity".into() }
    } else {
        format!("{f:?}")
    }
}

fn decimal_text(unscaled: i128, scale: u8) -> String {
    let neg = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let s = scale as usize;
    let body = if s == 0 {
        digits
    } else if digits.len() > s {
        format!("{}.{}", &digits[..digits.len() - s], &digits[digits.len() - s..])
    } else {
        format!("0.{}{}", "0".repeat(s - digits.len()), digits)
    };
    format!("'{}{}'", if neg { "-" } else { "" }, body)
}

/// `SET PARTITIONED BY` keys from the plan's newest partition spec, plus
/// warnings for fields DuckLake can't express (truncate, void, unknown,
/// nested source columns), which are dropped: the rewrite only chooses a
/// layout, so dropping a field never changes the data.
pub fn partition_keys(table: &TablePlan) -> (Vec<String>, Vec<String>) {
    let mut keys = vec![];
    let mut warnings = vec![];
    let Some(spec) = table.partition_specs.last() else {
        return (keys, warnings);
    };
    for f in &spec.fields {
        let Some(col) = table.columns.iter().find(|c| c.column_id == f.column_id) else {
            warnings.push(format!(
                "partition field on column id {} dropped: not a top-level column",
                f.column_id
            ));
            continue;
        };
        let q = quote_ident(&col.name);
        let key = match &f.transform {
            Transform::Identity => q,
            Transform::Year => format!("year({q})"),
            Transform::Month => format!("month({q})"),
            Transform::Day => format!("day({q})"),
            Transform::Hour => format!("hour({q})"),
            Transform::Bucket(n) => format!("bucket({n}, {q})"),
            t => {
                warnings.push(format!(
                    "partition field {t:?}({}) dropped: DuckLake has no such transform",
                    col.name
                ));
                continue;
            }
        };
        keys.push(key);
    }
    (keys, warnings)
}

/// Identity partition column names of the newest spec: the default batch
/// columns for relation sources.
pub fn identity_partition_columns(table: &TablePlan) -> Vec<String> {
    let Some(spec) = table.partition_specs.last() else {
        return vec![];
    };
    spec.fields
        .iter()
        .filter(|f| f.transform == Transform::Identity)
        .filter_map(|f| table.columns.iter().find(|c| c.column_id == f.column_id))
        .map(|c| c.name.clone())
        .collect()
}

/// `CALL __dlm_rw.set_commit_message(...)`.
pub fn commit_message_sql(author: &str, message: &str, extra_info: &serde_json::Value) -> String {
    format!(
        "CALL {LAKE}.set_commit_message({}, {}, extra_info => {});",
        sql_str(author),
        sql_str(message),
        sql_str(&extra_info.to_string())
    )
}

/// One transaction: schema, table, partitioning, commit message.
pub fn create_table_sql(table: &TablePlan, author: &str, extra_info: &serde_json::Value) -> Result<String> {
    if table.columns.is_empty() {
        return Err(DlmError::Config(format!(
            "{}.{} has no planned columns",
            table.target_schema, table.target_table
        )));
    }
    let mut cols = vec![];
    for c in &table.columns {
        let mut d = format!("{} {}", quote_ident(&c.name), column_type(c)?);
        if !c.nullable {
            d.push_str(" NOT NULL");
        }
        cols.push(d);
    }
    let (keys, _) = partition_keys(table);
    let mut s = String::from("BEGIN;\n");
    s.push_str(&format!(
        "CREATE SCHEMA IF NOT EXISTS {LAKE}.{};\n",
        quote_ident(&table.target_schema)
    ));
    s.push_str(&format!("CREATE TABLE {} ({});\n", table_ref(table), cols.join(", ")));
    if !keys.is_empty() {
        s.push_str(&format!(
            "ALTER TABLE {} SET PARTITIONED BY ({});\n",
            table_ref(table),
            keys.join(", ")
        ));
    }
    s.push_str(&commit_message_sql(
        author,
        &format!("rewrite {} table {}: create", table.source_format, table.source.ident),
        extra_info,
    ));
    s.push_str("\nCOMMIT;\n");
    Ok(s)
}

/// Table options in their own transaction (see module docs). Plan options
/// first, then `data_inlining_row_limit = 0` when `disable_inlining`, so
/// rewrite output always lands in Parquet files the ledger can track.
pub fn options_sql(table: &TablePlan, disable_inlining: bool) -> Option<String> {
    let mut opts: BTreeMap<String, String> = table.options.clone();
    if disable_inlining {
        opts.entry("data_inlining_row_limit".into())
            .or_insert_with(|| "0".into());
    }
    // skip_stats_columns holds source field ids, which a rewritten table
    // doesn't share (DuckLake assigns its own column ids).
    opts.remove("skip_stats_columns");
    if opts.is_empty() {
        return None;
    }
    let mut s = String::from("BEGIN;\n");
    for (k, v) in &opts {
        s.push_str(&format!(
            "CALL {LAKE}.set_option({}, {}, schema => {}, table_name => {});\n",
            sql_str(k),
            sql_str(v),
            sql_str(&table.target_schema),
            sql_str(&table.target_table)
        ));
    }
    s.push_str("COMMIT;\n");
    Some(s)
}

fn named_args(base: Vec<String>, extra: &[String]) -> String {
    base.into_iter()
        .chain(extra.iter().cloned())
        .collect::<Vec<_>>()
        .join(", ")
}

fn file_list(files: &[SourceFile]) -> String {
    let l: Vec<String> = files.iter().map(|f| sql_str(&duckdb_path(f.path.as_str()))).collect();
    format!("[{}]", l.join(", "))
}

/// The `FROM` relation for a batch, without alias. `staged` is the staged
/// Parquet path for `RelationKind::Staged`.
pub fn relation_sql(source: &SourceRelation, scope: &BatchScope, staged: Option<&str>) -> Result<String> {
    let files = match scope {
        BatchScope::Files(f) => Some(f.as_slice()),
        _ => None,
    };
    let need_files = || files.ok_or_else(|| DlmError::Other("file-list source needs a file batch".into()));
    let common = |list: String| {
        vec![
            list,
            "union_by_name = true".to_string(),
            "hive_partitioning = false".to_string(),
            format!("filename = {}", sql_str(FILE_COL)),
        ]
    };
    Ok(match &source.kind {
        RelationKind::Parquet { .. } => {
            format!("read_parquet({})", named_args(common(file_list(need_files()?)), &[]))
        }
        RelationKind::Csv {
            options, all_varchar, ..
        } => {
            let mut base = common(file_list(need_files()?));
            if *all_varchar {
                base.push("all_varchar = true".into());
            }
            format!("read_csv({})", named_args(base, options))
        }
        RelationKind::Json { options, .. } => {
            format!("read_json({})", named_args(common(file_list(need_files()?)), options))
        }
        RelationKind::IcebergScan { metadata, options } => format!(
            "iceberg_scan({})",
            named_args(vec![sql_str(&duckdb_path(metadata))], options)
        ),
        RelationKind::Staged { .. } => {
            let p = staged.ok_or_else(|| DlmError::Other("staged source was not staged".into()))?;
            format!("read_parquet({})", sql_str(p))
        }
        RelationKind::Sql { relation, .. } => format!("(SELECT * FROM {relation})"),
    })
}

/// The `SELECT` list feeding `INSERT INTO lake.t (cols)`.
///
/// Per planned column, in order: a `column_exprs` override; the batch's
/// catalog partition value (`__p."col"`); the source column (`__s."col"`,
/// cast from text for `all_varchar` CSV); or a typed NULL when the source
/// lacks the column (an added column, or a batch whose files predate it).
/// `available` is the source's column list from DESCRIBE; `None` assumes
/// every column is present.
pub fn projection(
    table: &TablePlan,
    source: &SourceRelation,
    partition_cols: &BTreeSet<String>,
    available: Option<&[String]>,
) -> Result<Vec<String>> {
    let avail: Option<BTreeSet<String>> = available.map(|a| a.iter().map(|s| s.to_lowercase()).collect());
    let text = matches!(source.kind, RelationKind::Csv { all_varchar: true, .. });
    let mut out = vec![];
    for c in &table.columns {
        let ty = column_type(c)?;
        let q = quote_ident(&c.name);
        let e = if let Some(o) = source.column_exprs.get(&c.name) {
            o.clone()
        } else if partition_cols.contains(&c.name) {
            format!("{PART}.{q}")
        } else if avail.as_ref().is_none_or(|a| a.contains(&c.name.to_lowercase())) {
            if text {
                format!("CAST({SRC}.{q} AS {ty})")
            } else {
                format!("{SRC}.{q}")
            }
        } else {
            format!("CAST(NULL AS {ty})")
        };
        out.push(e);
    }
    Ok(out)
}

/// Partition columns carried by the files of a batch.
pub fn batch_partition_columns(files: &[SourceFile]) -> BTreeSet<String> {
    files
        .iter()
        .flat_map(|f| f.partition.iter().map(|(n, _)| n.clone()))
        .collect()
}

/// `JOIN (VALUES (file, v1, v2), ...) AS __p(__dlm_file, c1, c2) ON ...`:
/// catalog partition values per file, typed by the planned columns.
pub fn partition_join(table: &TablePlan, files: &[SourceFile], cols: &BTreeSet<String>) -> Result<String> {
    let typed: Vec<(&String, DataType)> = cols
        .iter()
        .map(|n| {
            table
                .columns
                .iter()
                .find(|c| &c.name == n)
                .map(|c| (n, planned_type(c)))
                .ok_or_else(|| DlmError::Config(format!("partition column '{n}' is not a planned column")))
        })
        .collect::<Result<_>>()?;
    let mut rows = vec![];
    for f in files {
        let mut r = vec![sql_str(&duckdb_path(f.path.as_str()))];
        for (n, ty) in &typed {
            let v = f
                .partition
                .iter()
                .find(|(k, _)| k == *n)
                .map(|(_, v)| v.clone())
                .unwrap_or(Value::Null);
            r.push(value_literal(&v, ty)?);
        }
        rows.push(format!("({})", r.join(", ")));
    }
    let mut names = vec![quote_ident(FILE_COL)];
    names.extend(typed.iter().map(|(n, _)| quote_ident(n)));
    Ok(format!(
        " JOIN (VALUES {}) AS {PART}({}) ON {SRC}.{f} = {PART}.{f}",
        rows.join(", "),
        names.join(", "),
        f = quote_ident(FILE_COL)
    ))
}

/// The `SELECT` that reads one batch from the source (no INSERT).
pub fn batch_select_sql(
    table: &TablePlan,
    source: &SourceRelation,
    batch: &Batch,
    staged: Option<&str>,
    available: Option<&[String]>,
) -> Result<String> {
    let rel = relation_sql(source, &batch.scope, staged)?;
    let (pcols, join) = match &batch.scope {
        BatchScope::Files(files) => {
            let pc = batch_partition_columns(files);
            let j = if pc.is_empty() {
                String::new()
            } else {
                partition_join(table, files, &pc)?
            };
            (pc, j)
        }
        _ => (BTreeSet::new(), String::new()),
    };
    let proj = projection(table, source, &pcols, available)?;
    let wh = match &batch.scope {
        BatchScope::Filter { predicate, .. } => format!(" WHERE {predicate}"),
        _ => String::new(),
    };
    Ok(format!("SELECT {} FROM {rel} AS {SRC}{join}{wh}", proj.join(", ")))
}

/// One transaction: commit message, then `INSERT INTO lake.t SELECT ...`.
pub fn insert_batch_sql(
    table: &TablePlan,
    source: &SourceRelation,
    batch: &Batch,
    staged: Option<&str>,
    available: Option<&[String]>,
    author: &str,
    extra_info: &serde_json::Value,
) -> Result<String> {
    let cols: Vec<String> = table.columns.iter().map(|c| quote_ident(&c.name)).collect();
    let select = batch_select_sql(table, source, batch, staged, available)?;
    let mut s = String::from("BEGIN;\n");
    s.push_str(&commit_message_sql(
        author,
        &format!(
            "rewrite {} table {}: batch {}/{} ({})",
            table.source_format,
            table.source.ident,
            batch.index + 1,
            batch.of,
            batch.label
        ),
        extra_info,
    ));
    s.push('\n');
    s.push_str(&format!(
        "INSERT INTO {} ({}) {select};\n",
        table_ref(table),
        cols.join(", ")
    ));
    s.push_str("COMMIT;\n");
    Ok(s)
}

/// Source setup statements (SQL relations bring their own).
pub fn source_setup(source: &SourceRelation) -> Vec<String> {
    match &source.kind {
        RelationKind::Sql { setup_sql, .. } => setup_sql.clone(),
        _ => vec![],
    }
}

/// `SELECT DISTINCT` over the batch columns, rendered as text plus a null
/// flag so the batch predicate can be rebuilt exactly.
pub fn distinct_values_sql(relation: &str, cols: &[String]) -> String {
    let sel: Vec<String> = cols
        .iter()
        .enumerate()
        .flat_map(|(i, c)| {
            let q = quote_ident(c);
            [
                format!("CAST({SRC}.{q} AS VARCHAR) AS v{i}"),
                format!("({SRC}.{q} IS NULL) AS n{i}"),
            ]
        })
        .collect();
    let ord: Vec<String> = (0..cols.len())
        .flat_map(|i| [format!("n{i}"), format!("v{i}")])
        .collect();
    format!(
        "SELECT DISTINCT {} FROM {relation} AS {SRC} ORDER BY {}",
        sel.join(", "),
        ord.join(", ")
    )
}

/// Everything a rewrite would send, for dry runs and tests.
#[derive(Debug, Clone, PartialEq)]
pub struct RewriteSql {
    pub create: String,
    pub options: Option<String>,
    /// `(batch key, transaction)`.
    pub batches: Vec<(String, String)>,
}

/// Build the whole statement list without DuckDB. Batches of file sources
/// assume every planned column is present in the files (the executor
/// DESCRIBEs each batch instead).
pub fn build_rewrite_sql(
    table: &TablePlan,
    source: &SourceRelation,
    batches: &[Batch],
    staged: Option<&str>,
    author: &str,
    extra: &dyn Fn(Option<&Batch>) -> serde_json::Value,
    disable_inlining: bool,
) -> Result<RewriteSql> {
    let create = create_table_sql(table, author, &extra(None))?;
    let options = options_sql(table, disable_inlining);
    let batches = batches
        .iter()
        .map(|b| {
            Ok((
                b.key.clone(),
                insert_batch_sql(table, source, b, staged, None, author, &extra(Some(b)))?,
            ))
        })
        .collect::<Result<_>>()?;
    Ok(RewriteSql {
        create,
        options,
        batches,
    })
}
