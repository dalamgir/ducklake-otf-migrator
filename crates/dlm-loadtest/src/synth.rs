//! Synthetic catalog generator.
//!
//! Writes a DuckLake catalog's rows straight into Postgres with binary COPY,
//! shaped like a migrated lake: many tables created in one import snapshot,
//! files spread over a long snapshot history, some ended files (compaction
//! history), and dropped tables whose stats rows stay behind, as the extension
//! leaves them (`DropTables` ends rows but never deletes `ducklake_table_stats`
//! or `ducklake_table_column_stats`).
//!
//! Every table has `columns` BIGINT columns. Column 1 (`c0`) is a sequence
//! whose per-file min/max ranges are disjoint, so an equality filter on it
//! prunes every file but one. Columns 2..=stats_columns get wide, overlapping
//! ranges that prune nothing.

use anyhow::{Context, Result};
use dlm_model::spec::SpecVersion;
use futures_util::pin_mut;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant, SystemTime};
use tokio_postgres::Client;
use tokio_postgres::binary_copy::BinaryCopyInWriter;
use tokio_postgres::types::{ToSql, Type};

/// A COPY row: each argument is a reference to a value that implements `ToSql`.
macro_rules! row {
    ($($e:expr),* $(,)?) => { &[$($e as &(dyn ToSql + Sync)),*] };
}

pub const ROWS_PER_FILE: i64 = 100_000;
pub const BYTES_PER_FILE: i64 = 64 << 20;
pub const C0_STRIDE: i64 = 1_000;

#[derive(Debug, Clone, Serialize, Deserialize, clap::Args)]
pub struct Scale {
    /// Live tables.
    #[arg(long, default_value_t = 1_000)]
    pub tables: u32,
    /// Dropped tables (their table, column and file rows are ended; stats rows stay).
    #[arg(long, default_value_t = 0)]
    pub dropped_tables: u32,
    /// Columns per table.
    #[arg(long, default_value_t = 20)]
    pub columns: u32,
    /// Columns with per-file min/max stats rows (the rest get none).
    #[arg(long, default_value_t = 20)]
    pub stats_columns: u32,
    /// Live data files across all live tables.
    #[arg(long, default_value_t = 1_000_000)]
    pub files: u64,
    /// Ended (historical) data files across live tables, e.g. compaction inputs.
    #[arg(long, default_value_t = 0)]
    pub ended_files: u64,
    /// Data files per dropped table (all ended at the drop).
    #[arg(long, default_value_t = 10)]
    pub files_per_dropped_table: u32,
    /// Snapshots in the catalog, including snapshot 0.
    #[arg(long, default_value_t = 10_000)]
    pub snapshots: u64,
    /// Zipf exponent for files per table (0 = uniform, 1 = top table holds ~1/H(n) of files).
    #[arg(long, default_value_t = 1.0)]
    pub skew: f64,
    /// RNG seed, so a scale point regenerates identically.
    #[arg(long, default_value_t = 42)]
    pub seed: u64,
}

impl Scale {
    pub fn label(&self) -> String {
        format!(
            "t{}-d{}-c{}-k{}-f{}-e{}-s{}",
            self.tables,
            self.dropped_tables,
            self.columns,
            self.stats_columns,
            self.files,
            self.ended_files,
            self.snapshots
        )
    }
}

/// One generated data file, before ids are assigned. 16 bytes, so 50M files fit in 800 MB.
#[derive(Clone, Copy)]
struct FileRec {
    table: u32,
    begin: u32,
    /// 0 = live
    end: u32,
    /// Position of this file among its table's files, in begin order.
    ordinal: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Generated {
    pub scale: Scale,
    pub spec: SpecVersion,
    pub generate_secs: f64,
    pub rows_per_sec: f64,
    pub latest_snapshot: i64,
    /// table_id of the table with the most live files, and its live file count
    pub largest_table: (i64, u64),
    /// a table with the median number of live files
    pub median_table: (i64, u64),
    pub total_rows: u64,
}

/// table_id for live table index `t` (catalog id 0 is schema `main`).
pub fn table_id(t: u32) -> i64 {
    t as i64 + 1
}

pub async fn generate(clients: &[Client], schema: &str, spec: SpecVersion, scale: &Scale) -> Result<Generated> {
    anyhow::ensure!(scale.snapshots >= 3, "need at least 3 snapshots");
    anyhow::ensure!(scale.stats_columns <= scale.columns, "stats_columns must be <= columns");
    anyhow::ensure!(scale.snapshots < u32::MAX as u64, "too many snapshots");
    let started = Instant::now();
    let mut rng = StdRng::seed_from_u64(scale.seed);
    let c = &clients[0];
    let s_max = (scale.snapshots - 1) as u32; // last snapshot id
    let n_tables = scale.tables + scale.dropped_tables;

    // ---- plan files -------------------------------------------------------
    let weights: Vec<f64> = (0..scale.tables)
        .map(|i| 1.0 / ((i + 1) as f64).powf(scale.skew))
        .collect();
    let cumulative: Vec<f64> = weights
        .iter()
        .scan(0.0, |acc, w| {
            *acc += w;
            Some(*acc)
        })
        .collect();
    let total_w = *cumulative.last().unwrap_or(&1.0);
    let pick_table = |rng: &mut StdRng| -> u32 {
        let x = rng.random::<f64>() * total_w;
        cumulative.partition_point(|c| *c < x).min(scale.tables as usize - 1) as u32
    };
    // Dropped tables are dropped at a random snapshot in the second half of history.
    let drop_at: Vec<u32> = (0..scale.dropped_tables)
        .map(|_| rng.random_range(s_max / 2..s_max).max(3))
        .collect();

    let n_files = scale.files + scale.ended_files + scale.dropped_tables as u64 * scale.files_per_dropped_table as u64;
    let mut files: Vec<FileRec> = Vec::with_capacity(n_files as usize);
    // All tables are created at snapshot 1 (one import snapshot); files begin at 2..=s_max.
    for _ in 0..scale.files {
        let t = pick_table(&mut rng);
        files.push(FileRec {
            table: t,
            begin: rng.random_range(2..=s_max),
            end: 0,
            ordinal: 0,
        });
    }
    for _ in 0..scale.ended_files {
        let t = pick_table(&mut rng);
        let b = rng.random_range(2..s_max);
        files.push(FileRec {
            table: t,
            begin: b,
            end: rng.random_range(b + 1..=s_max),
            ordinal: 0,
        });
    }
    for (d, &at) in drop_at.iter().enumerate() {
        for _ in 0..scale.files_per_dropped_table {
            let b = rng.random_range(2..at);
            files.push(FileRec {
                table: scale.tables + d as u32,
                begin: b,
                end: at,
                ordinal: 0,
            });
        }
    }
    files.sort_unstable_by_key(|f| (f.begin, f.table));
    let mut per_table_count = vec![0u32; n_tables as usize];
    let mut per_table_live = vec![0u64; n_tables as usize];
    for f in files.iter_mut() {
        f.ordinal = per_table_count[f.table as usize];
        per_table_count[f.table as usize] += 1;
        if f.end == 0 {
            per_table_live[f.table as usize] += 1;
        }
    }
    // next_file_id after each snapshot = number of files with begin <= s
    let mut files_by_snapshot = vec![0u64; scale.snapshots as usize + 1];
    for f in &files {
        files_by_snapshot[f.begin as usize] += 1;
    }
    let mut inserted_into: Vec<Option<u32>> = vec![None; scale.snapshots as usize];
    for f in &files {
        inserted_into[f.begin as usize].get_or_insert(f.table);
    }

    // ---- snapshots ----------------------------------------------------------
    let has_snapshot0 = c
        .query_opt(
            &format!("SELECT 1 FROM {schema}.ducklake_snapshot WHERE snapshot_id = 0"),
            &[],
        )
        .await?
        .is_some();
    let mut drops_by_snapshot: std::collections::HashMap<u32, Vec<u32>> = Default::default();
    for (d, &at) in drop_at.iter().enumerate() {
        drops_by_snapshot.entry(at).or_default().push(scale.tables + d as u32);
    }
    let t0 = SystemTime::now() - Duration::from_secs(scale.snapshots);
    let mut total_rows = 0u64;
    {
        let snap_types = [Type::INT8, Type::TIMESTAMPTZ, Type::INT8, Type::INT8, Type::INT8];
        let chg_types = [Type::INT8, Type::VARCHAR, Type::VARCHAR, Type::VARCHAR, Type::VARCHAR];
        let sink = c
            .copy_in(&format!(
                "COPY {schema}.ducklake_snapshot (snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) FROM STDIN BINARY"
            ))
            .await?;
        let w = BinaryCopyInWriter::new(sink, &snap_types);
        pin_mut!(w);
        let mut schema_version = 0i64;
        let mut next_file = 0i64;
        let mut changes: Vec<(i64, String)> = Vec::with_capacity(scale.snapshots as usize);
        for s in 0..scale.snapshots as u32 {
            next_file += files_by_snapshot[s as usize] as i64;
            let change = if s == 0 {
                "created_schema:\"main\"".to_string()
            } else if s == 1 {
                schema_version += 1;
                format!("created_table:{n_tables} tables")
            } else if let Some(dropped) = drops_by_snapshot.get(&s) {
                schema_version += 1;
                dropped
                    .iter()
                    .map(|t| format!("dropped_table:{}", table_id(*t)))
                    .collect::<Vec<_>>()
                    .join(",")
            } else if let Some(t) = inserted_into[s as usize] {
                format!("inserted_into_table:{}", table_id(t))
            } else {
                // A snapshot that only touched something we do not model (e.g. a view).
                "altered_view:0".to_string()
            };
            if s == 0 && has_snapshot0 {
                continue;
            }
            let next_catalog = if s == 0 { 1 } else { n_tables as i64 + 1 };
            let ts = t0 + Duration::from_secs(s as u64);
            w.as_mut()
                .write(row![&(s as i64), &ts, &schema_version, &next_catalog, &next_file])
                .await?;
            changes.push((s as i64, change));
        }
        w.finish().await?;
        let sink = c
            .copy_in(&format!(
                "COPY {schema}.ducklake_snapshot_changes (snapshot_id, changes_made, author, commit_message, commit_extra_info) FROM STDIN BINARY"
            ))
            .await?;
        let w = BinaryCopyInWriter::new(sink, &chg_types);
        pin_mut!(w);
        let author = Some("dlm-loadtest".to_string());
        let none: Option<String> = None;
        for (s, ch) in &changes {
            w.as_mut().write(row![s, ch, &author, &none, &none]).await?;
        }
        w.finish().await?;
        total_rows += 2 * changes.len() as u64;
    }
    if !has_snapshot0 {
        let extra = if spec == SpecVersion::V1_1 {
            ", parent_schema_id"
        } else {
            ""
        };
        let extra_v = if spec == SpecVersion::V1_1 { ", NULL" } else { "" };
        c.batch_execute(&format!(
            "INSERT INTO {schema}.ducklake_schema (schema_id, schema_uuid, begin_snapshot, end_snapshot, schema_name, path, path_is_relative{extra}) \
             VALUES (0, '{}'::UUID, 0, NULL, 'main', 'main/', true{extra_v});",
            uuid::Uuid::new_v4()
        ))
        .await?;
    }

    // ---- tables, columns, table stats ------------------------------------------
    {
        let sink = c
            .copy_in(&format!(
                "COPY {schema}.ducklake_table (table_id, table_uuid, begin_snapshot, end_snapshot, schema_id, table_name, path, path_is_relative) FROM STDIN BINARY"
            ))
            .await?;
        let w = BinaryCopyInWriter::new(
            sink,
            &[
                Type::INT8,
                Type::UUID,
                Type::INT8,
                Type::INT8,
                Type::INT8,
                Type::VARCHAR,
                Type::VARCHAR,
                Type::BOOL,
            ],
        );
        pin_mut!(w);
        for t in 0..n_tables {
            let end: Option<i64> = end_of_table(t, scale, &drop_at);
            let id = table_id(t);
            let name = if end.is_some() {
                format!("dropped_t{id}")
            } else {
                format!("t{id}")
            };
            let path = format!("t{id}/");
            w.as_mut()
                .write(row![
                    &id,
                    &uuid::Uuid::new_v4(),
                    &1i64,
                    &end,
                    &0i64,
                    &name,
                    &path,
                    &true
                ])
                .await?;
        }
        w.finish().await?;

        let sink = c
            .copy_in(&format!(
                "COPY {schema}.ducklake_column (column_id, begin_snapshot, end_snapshot, table_id, column_order, column_name, column_type, initial_default, default_value, nulls_allowed, parent_column, default_value_type, default_value_dialect) FROM STDIN BINARY"
            ))
            .await?;
        let w = BinaryCopyInWriter::new(
            sink,
            &[
                Type::INT8,
                Type::INT8,
                Type::INT8,
                Type::INT8,
                Type::INT8,
                Type::VARCHAR,
                Type::VARCHAR,
                Type::VARCHAR,
                Type::VARCHAR,
                Type::BOOL,
                Type::INT8,
                Type::VARCHAR,
                Type::VARCHAR,
            ],
        );
        pin_mut!(w);
        let none_s: Option<String> = None;
        let none_i: Option<i64> = None;
        let ty = "int64".to_string();
        let literal = Some("literal".to_string());
        for t in 0..n_tables {
            let end = end_of_table(t, scale, &drop_at);
            for col in 1..=scale.columns as i64 {
                let name = format!("c{}", col - 1);
                w.as_mut()
                    .write(row![
                        &col,
                        &1i64,
                        &end,
                        &table_id(t),
                        &col,
                        &name,
                        &ty,
                        &none_s,
                        &none_s,
                        &true,
                        &none_i,
                        &literal,
                        &none_s,
                    ])
                    .await?;
            }
        }
        w.finish().await?;

        let mut tsv = String::new();
        for t in 0..n_tables {
            tsv.push_str(&format!("({},1,{})", 1, table_id(t)));
            tsv.push(if t + 1 == n_tables { ';' } else { ',' });
        }
        c.batch_execute(&format!(
            "INSERT INTO {schema}.ducklake_schema_versions (begin_snapshot, schema_version, table_id) VALUES {tsv}"
        ))
        .await?;

        let sink = c
            .copy_in(&format!("COPY {schema}.ducklake_table_stats (table_id, record_count, next_row_id, file_size_bytes) FROM STDIN BINARY"))
            .await?;
        let w = BinaryCopyInWriter::new(sink, &[Type::INT8, Type::INT8, Type::INT8, Type::INT8]);
        pin_mut!(w);
        for t in 0..n_tables {
            let live = per_table_live[t as usize] as i64;
            let all = per_table_count[t as usize] as i64;
            w.as_mut()
                .write(row![
                    &table_id(t),
                    &(live * ROWS_PER_FILE),
                    &(all * ROWS_PER_FILE),
                    &(live * BYTES_PER_FILE)
                ])
                .await?;
        }
        w.finish().await?;

        let exact = spec == SpecVersion::V1_1;
        let cols = if exact {
            "table_id, column_id, contains_null, contains_nan, min_value, max_value, extra_stats, min_is_exact, max_is_exact"
        } else {
            "table_id, column_id, contains_null, contains_nan, min_value, max_value, extra_stats"
        };
        let mut types = vec![
            Type::INT8,
            Type::INT8,
            Type::BOOL,
            Type::BOOL,
            Type::VARCHAR,
            Type::VARCHAR,
            Type::VARCHAR,
        ];
        if exact {
            types.extend([Type::BOOL, Type::BOOL]);
        }
        let sink = c
            .copy_in(&format!(
                "COPY {schema}.ducklake_table_column_stats ({cols}) FROM STDIN BINARY"
            ))
            .await?;
        let w = BinaryCopyInWriter::new(sink, &types);
        pin_mut!(w);
        for t in 0..n_tables {
            let n = per_table_count[t as usize] as i64;
            for col in 1..=scale.columns as i64 {
                let (lo, hi) = if col == 1 {
                    (0, n * C0_STRIDE)
                } else {
                    (0, 1_000_000_000)
                };
                let (lo, hi) = (lo.to_string(), hi.to_string());
                let tid = table_id(t);
                let no_extra: Option<String> = None;
                let mut row: Vec<&(dyn ToSql + Sync)> = vec![&tid, &col, &false, &false, &lo, &hi, &no_extra];
                if exact {
                    row.push(&true);
                    row.push(&true);
                }
                w.as_mut().write(&row).await?;
            }
        }
        w.finish().await?;
        total_rows += n_tables as u64 * (3 + 2 * scale.columns as u64);
    }

    // ---- data files and file column stats, in parallel chunks --------------------
    let files = std::sync::Arc::new(files);
    let workers = clients.len();
    let chunk = files.len().div_ceil(workers).max(1);
    let mut futs = Vec::new();
    for (w_idx, client) in clients.iter().enumerate() {
        let lo = (w_idx * chunk).min(files.len());
        let hi = ((w_idx + 1) * chunk).min(files.len());
        futs.push(copy_files(client, schema, spec, scale, files.clone(), lo, hi));
    }
    for r in futures_util::future::join_all(futs).await {
        total_rows += r?;
    }

    // ---- analyze ------------------------------------------------------------------
    c.batch_execute(&format!("ANALYZE {schema}.ducklake_data_file; ANALYZE {schema}.ducklake_file_column_stats; ANALYZE {schema}.ducklake_snapshot; ANALYZE {schema}.ducklake_snapshot_changes; ANALYZE {schema}.ducklake_table; ANALYZE {schema}.ducklake_column; ANALYZE {schema}.ducklake_table_stats; ANALYZE {schema}.ducklake_table_column_stats;"))
        .await
        .context("ANALYZE")?;

    let mut live_sorted: Vec<(u64, u32)> = (0..scale.tables).map(|t| (per_table_live[t as usize], t)).collect();
    live_sorted.sort_unstable();
    let (lc, lt) = *live_sorted.last().unwrap();
    let (mc, mt) = live_sorted[live_sorted.len() / 2];
    let secs = started.elapsed().as_secs_f64();
    Ok(Generated {
        scale: scale.clone(),
        spec,
        generate_secs: secs,
        rows_per_sec: total_rows as f64 / secs,
        latest_snapshot: s_max as i64,
        largest_table: (table_id(lt), lc),
        median_table: (table_id(mt), mc),
        total_rows,
    })
}

fn end_of_table(t: u32, scale: &Scale, drop_at: &[u32]) -> Option<i64> {
    (t >= scale.tables).then(|| drop_at[(t - scale.tables) as usize] as i64)
}

async fn copy_files(
    c: &Client,
    schema: &str,
    spec: SpecVersion,
    scale: &Scale,
    files: std::sync::Arc<Vec<FileRec>>,
    lo: usize,
    hi: usize,
) -> Result<u64> {
    if lo >= hi {
        return Ok(0);
    }
    let v11 = spec == SpecVersion::V1_1;
    let df_cols = if v11 {
        "data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path, path_is_relative, file_format, record_count, file_size_bytes, footer_size, row_id_start, partition_id, encryption_key, mapping_id, partial_max, row_group_count"
    } else {
        "data_file_id, table_id, begin_snapshot, end_snapshot, file_order, path, path_is_relative, file_format, record_count, file_size_bytes, footer_size, row_id_start, partition_id, encryption_key, mapping_id, partial_max"
    };
    let mut df_types = vec![
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::VARCHAR,
        Type::BOOL,
        Type::VARCHAR,
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::VARCHAR,
        Type::INT8,
        Type::INT8,
    ];
    if v11 {
        df_types.push(Type::INT8);
    }
    let fcs_cols = if v11 {
        "data_file_id, table_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan, extra_stats, min_is_exact, max_is_exact"
    } else {
        "data_file_id, table_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value, contains_nan, extra_stats"
    };
    let mut fcs_types = vec![
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::INT8,
        Type::VARCHAR,
        Type::VARCHAR,
        Type::BOOL,
        Type::VARCHAR,
    ];
    if v11 {
        fcs_types.extend([Type::BOOL, Type::BOOL]);
    }
    let mut rows = 0u64;
    {
        let sink = c
            .copy_in(&format!(
                "COPY {schema}.ducklake_data_file ({df_cols}) FROM STDIN BINARY"
            ))
            .await?;
        let w = BinaryCopyInWriter::new(sink, &df_types);
        pin_mut!(w);
        let none_i: Option<i64> = None;
        let none_s: Option<String> = None;
        let parquet = "parquet".to_string();
        let footer = 16_384i64;
        let row_groups = Some(1i64);
        for (i, f) in files[lo..hi].iter().enumerate() {
            let id = (lo + i) as i64;
            let end: Option<i64> = (f.end != 0).then_some(f.end as i64);
            let path = format!("f{id}.parquet");
            let row_id_start = f.ordinal as i64 * ROWS_PER_FILE;
            let mut row: Vec<&(dyn ToSql + Sync)> = vec![
                &id,
                &0i64,
                &0i64,
                &end,
                &none_i,
                &path,
                &true,
                &parquet,
                &ROWS_PER_FILE,
                &BYTES_PER_FILE,
                &footer,
                &row_id_start,
                &none_i,
                &none_s,
                &none_i,
                &none_i,
            ];
            let tid = table_id(f.table);
            let begin = f.begin as i64;
            row[1] = &tid;
            row[2] = &begin;
            if v11 {
                row.push(&row_groups);
            }
            w.as_mut().write(&row).await?;
        }
        w.finish().await?;
        rows += (hi - lo) as u64;
    }
    if scale.stats_columns > 0 {
        let sink = c
            .copy_in(&format!(
                "COPY {schema}.ducklake_file_column_stats ({fcs_cols}) FROM STDIN BINARY"
            ))
            .await?;
        let w = BinaryCopyInWriter::new(sink, &fcs_types);
        pin_mut!(w);
        let wide_lo = "0".to_string();
        let wide_hi = "1000000000".to_string();
        let zero = 0i64;
        let size = BYTES_PER_FILE / scale.columns as i64;
        let none_s: Option<String> = None;
        for (i, f) in files[lo..hi].iter().enumerate() {
            let id = (lo + i) as i64;
            let tid = table_id(f.table);
            let c0_lo = (f.ordinal as i64 * C0_STRIDE).to_string();
            let c0_hi = (f.ordinal as i64 * C0_STRIDE + C0_STRIDE - 1).to_string();
            for col in 1..=scale.stats_columns as i64 {
                let (mn, mx) = if col == 1 {
                    (&c0_lo, &c0_hi)
                } else {
                    (&wide_lo, &wide_hi)
                };
                let mut row: Vec<&(dyn ToSql + Sync)> =
                    vec![&id, &tid, &col, &size, &ROWS_PER_FILE, &zero, mn, mx, &false, &none_s];
                if v11 {
                    row.push(&true);
                    row.push(&true);
                }
                w.as_mut().write(&row).await?;
            }
        }
        w.finish().await?;
        rows += (hi - lo) as u64 * scale.stats_columns as u64;
    }
    Ok(rows)
}
