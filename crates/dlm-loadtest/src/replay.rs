//! Replays the catalog queries the DuckLake extension sends to Postgres, and
//! times them against the synthetic catalog.
//!
//! The SQL is copied from duckdb/ducklake `v2.0-cyanoptera` (1f386d5), file
//! `src/storage/ducklake_metadata_manager.cpp`, with placeholders filled the
//! way the Postgres metadata manager fills them:
//!
//! * `latest_snapshot`: `LatestSnapshotQuery`, run at the start of every transaction.
//! * `commit_read`: `SnapshotAndStatsAndChangesQuery`, run when a commit is
//!   retried after another writer committed first (`CheckForConflicts` in
//!   `ducklake_transaction_state.cpp`). It reads `ducklake_table_stats LEFT
//!   JOIN ducklake_table_column_stats` for the whole catalog, dropped tables
//!   included: the query behind PostHog's three-minute commits. The
//!   extension's first-use stats load in each connection reads the same join.
//! * `file_list` / `file_list_pruned`: `GenerateFileListQuery` for a scan
//!   without a filter and with `c0 = <constant>`. The pruned form matches,
//!   clause for clause, the SQL the extension was seen sending in the Postgres
//!   log (`SELECT count(*) FROM t WHERE c0 = x`), minus its `COPY (...) TO
//!   STDOUT (FORMAT binary)` wrapper.
//! * `commit_one_file`: the retry path of a one-file insert. One transaction
//!   with `commit_read` plus the writes a one-file insert makes: `InsertSnapshotSql`, `WriteSnapshotChangesSql`, a
//!   data file row, its column stats, and `UpdateGlobalTableStatsSql`.
//! * `catalog_load`: the two `BuildCatalogForSnapshot` queries for schemas and
//!   tables with columns. The extension runs these inside DuckDB over
//!   postgres_scanner, using DuckDB's `LIST({...})`; here `LIST` becomes
//!   `json_agg(json_build_object(...))`, so this one is an approximation of
//!   attach cost. The `e2e` command measures the real attach.

use anyhow::Result;
use dlm_model::spec::SpecVersion;
use serde::{Deserialize, Serialize};
use std::time::Instant;
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::synth::{C0_STRIDE, ROWS_PER_FILE};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Timing {
    pub name: String,
    pub runs: usize,
    pub min_ms: f64,
    pub p50_ms: f64,
    pub max_ms: f64,
    /// rows returned by the query (last run)
    pub rows: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelSize {
    pub table: String,
    pub rows: i64,
    pub total_bytes: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Measured {
    pub with_indexes: bool,
    pub timings: Vec<Timing>,
    pub sizes: Vec<RelSize>,
}

pub struct Ctx<'a> {
    pub client: &'a Client,
    pub schema: &'a str,
    pub spec: SpecVersion,
    pub columns: u32,
    pub stats_columns: u32,
}

impl Ctx<'_> {
    fn sub(&self, q: &str, snapshot: i64) -> String {
        q.replace("{METADATA_CATALOG}", self.schema)
            .replace("{SNAPSHOT_ID}", &snapshot.to_string())
    }

    pub async fn latest_snapshot(&self) -> Result<i64> {
        let row = self
            .client
            .query_one(
                &format!("SELECT MAX(snapshot_id) FROM {}.ducklake_snapshot", self.schema),
                &[],
            )
            .await?;
        Ok(row.get(0))
    }

    pub fn latest_snapshot_query(&self) -> String {
        self.sub(
            r#"SELECT snapshot_id, schema_version, next_catalog_id, next_file_id,
(SELECT MAX(value) FROM {METADATA_CATALOG}.ducklake_metadata WHERE key = 'version')
FROM {METADATA_CATALOG}.ducklake_snapshot
WHERE snapshot_id = (SELECT MAX(snapshot_id) FROM {METADATA_CATALOG}.ducklake_snapshot);"#,
            0,
        )
    }

    pub fn commit_read_query(&self, snapshot: i64) -> String {
        let (pad, cols) = if self.spec == SpecVersion::V1_1 {
            (
                ",\n    NULL AS min_is_exact,\n    NULL AS max_is_exact",
                ",\n    min_is_exact,\n    max_is_exact",
            )
        } else {
            ("", "")
        };
        let q = format!(
            r#"
SELECT
    snapshot_id,
    schema_version,
    next_catalog_id,
    next_file_id,
    COALESCE((
            SELECT STRING_AGG(changes_made, ',')
            FROM {{METADATA_CATALOG}}.ducklake_snapshot_changes c
            WHERE c.snapshot_id > {{SNAPSHOT_ID}}
            ),'') AS changes,
    NULL AS table_id,
    NULL AS column_id,
    NULL AS record_count,
    NULL AS next_row_id,
    NULL AS file_size_bytes,
    NULL AS contains_null,
    NULL AS contains_nan,
    NULL AS min_value,
    NULL AS max_value,
    NULL AS extra_stats{pad}
    FROM {{METADATA_CATALOG}}.ducklake_snapshot
    WHERE snapshot_id = (
        SELECT MAX(snapshot_id)
        FROM {{METADATA_CATALOG}}.ducklake_snapshot)
UNION ALL
SELECT
    NULL,
    NULL,
    NULL,
    NULL,
    NULL,
    table_id,
    column_id,
    record_count,
    next_row_id,
    file_size_bytes,
    contains_null,
    contains_nan,
    min_value,
    max_value,
    extra_stats{cols}
FROM {{METADATA_CATALOG}}.ducklake_table_stats
LEFT JOIN {{METADATA_CATALOG}}.ducklake_table_column_stats
    USING (table_id)
ORDER BY table_id ASC NULLS FIRST;
"#
        );
        self.sub(&q, snapshot)
    }

    fn file_select_list(prefix: &str) -> String {
        format!(
            "{p}.path AS {p}_path, {p}.path_is_relative AS {p}_path_is_relative, {p}.file_size_bytes AS {p}_file_size_bytes, {p}.footer_size AS {p}_footer_size",
            p = prefix
        )
    }

    /// `GenerateFileListQuery` for `FileListType::SCAN`. With `c0_eq`, adds the
    /// stats CTE and condition an equality filter on column 1 produces.
    pub fn file_list_query(&self, table_id: i64, snapshot: i64, c0_eq: Option<i64>) -> String {
        let s = self.schema;
        let (cte, join, cond) = match c0_eq {
            Some(x) => (
                format!(
                    "WITH col_1_stats AS (\n  SELECT data_file_id, CASE WHEN value_count = 0 AND null_count = 0 THEN NULL ELSE value_count END AS value_count, max_value, min_value\n  FROM {s}.ducklake_file_column_stats\n  WHERE column_id = 1 AND table_id = {table_id}\n)\n"
                ),
                "\nLEFT JOIN col_1_stats ON col_1_stats.data_file_id = data.data_file_id".to_string(),
                format!(
                    "\nAND (col_1_stats.data_file_id IS NULL OR ((col_1_stats.value_count IS NULL OR col_1_stats.value_count > 0) AND (col_1_stats.max_value IS NULL OR col_1_stats.min_value IS NULL OR ({x} BETWEEN col_1_stats.min_value::BIGINT AND col_1_stats.max_value::BIGINT))))"
                ),
            ),
            None => (String::new(), String::new(), String::new()),
        };
        let select = format!(
            "data.data_file_id, {}, CASE WHEN data.file_format = 'parquet' THEN NULL ELSE data.file_format END AS data_unsupported_format, data.row_id_start, data.begin_snapshot, data.partial_max, data.mapping_id, {}, del.format AS del_format",
            Self::file_select_list("data"),
            Self::file_select_list("del")
        );
        let q = format!(
            r#"{cte}
SELECT {select}
FROM {s}.ducklake_data_file data
{join}
LEFT JOIN (
    SELECT *
    FROM {s}.ducklake_delete_file
    WHERE table_id={table_id}  AND {{SNAPSHOT_ID}} >= begin_snapshot
          AND ({{SNAPSHOT_ID}} < end_snapshot OR end_snapshot IS NULL)
    ) del ON del.data_file_id = data.data_file_id
WHERE data.table_id={table_id} AND {{SNAPSHOT_ID}} >= data.begin_snapshot AND ({{SNAPSHOT_ID}} < data.end_snapshot OR data.end_snapshot IS NULL)
		{cond}"#
        );
        self.sub(&q, snapshot)
    }

    pub fn catalog_load_queries(&self, snapshot: i64) -> [String; 2] {
        let parent = if self.spec == SpecVersion::V1_1 {
            ", parent_schema_id"
        } else {
            ""
        };
        let schemas = format!(
            r#"
SELECT schema_id, schema_uuid::VARCHAR, schema_name, path, path_is_relative{parent}
FROM {{METADATA_CATALOG}}.ducklake_schema
WHERE {{SNAPSHOT_ID}} >= begin_snapshot AND ({{SNAPSHOT_ID}} < end_snapshot OR end_snapshot IS NULL)
"#
        );
        let tables = r#"
SELECT schema_id, tbl.table_id, table_uuid::VARCHAR, table_name,
	(
		SELECT json_agg(json_build_object('key', key, 'value', value))
		FROM {METADATA_CATALOG}.ducklake_tag tag
		WHERE object_id=table_id AND
		      {SNAPSHOT_ID} >= tag.begin_snapshot AND ({SNAPSHOT_ID} < tag.end_snapshot OR tag.end_snapshot IS NULL)
	) AS tag,
	(
		SELECT json_agg(json_build_object('name', table_name, 'schema_version', schema_version))
		FROM {METADATA_CATALOG}.ducklake_inlined_data_tables inlined_data_tables
		WHERE inlined_data_tables.table_id = tbl.table_id
	) AS inlined_data_tables,
	path, path_is_relative,
	col.column_id, column_name, column_type, initial_default, default_value, nulls_allowed, parent_column,
	(
		SELECT json_agg(json_build_object('key', key, 'value', value))
		FROM {METADATA_CATALOG}.ducklake_column_tag col_tag
		WHERE col_tag.table_id=tbl.table_id AND col_tag.column_id=col.column_id AND
		      {SNAPSHOT_ID} >= col_tag.begin_snapshot AND ({SNAPSHOT_ID} < col_tag.end_snapshot OR col_tag.end_snapshot IS NULL)
	) AS column_tags, default_value_type
FROM {METADATA_CATALOG}.ducklake_table tbl
LEFT JOIN (
	SELECT *
	FROM {METADATA_CATALOG}.ducklake_column
	WHERE {SNAPSHOT_ID} >= begin_snapshot AND ({SNAPSHOT_ID} < end_snapshot OR end_snapshot IS NULL)
) col USING (table_id)
WHERE {SNAPSHOT_ID} >= tbl.begin_snapshot AND ({SNAPSHOT_ID} < tbl.end_snapshot OR tbl.end_snapshot IS NULL)
ORDER BY table_id ASC, parent_column ASC NULLS FIRST, column_order ASC
"#;
        [self.sub(&schemas, snapshot), self.sub(tables, snapshot)]
    }

    /// The writes a one-file insert into `table_id` commits, preceded by the
    /// commit-time read, in one transaction.
    pub async fn commit_one_file(&self, table_id: i64) -> Result<u64> {
        let s = self.schema;
        let v11 = self.spec == SpecVersion::V1_1;
        let tx_snapshot = self.latest_snapshot().await?;
        let mut sql = String::from("BEGIN;\n");
        sql.push_str(&self.commit_read_query(tx_snapshot));
        sql.push('\n');
        let rows = run_simple(self.client, &sql).await?;
        let head = self
            .client
            .query_one(&format!("SELECT snapshot_id, schema_version, next_catalog_id, next_file_id FROM {s}.ducklake_snapshot WHERE snapshot_id = $1"), &[&tx_snapshot])
            .await?;
        let (snap, sv, nci, nfi): (i64, i64, i64, i64) = (head.get(0), head.get(1), head.get(2), head.get(3));
        let new_snap = snap + 1;
        let file_id = nfi;
        let stats = self
            .client
            .query_one(&format!("SELECT record_count, next_row_id, file_size_bytes FROM {s}.ducklake_table_stats WHERE table_id = $1"), &[&table_id])
            .await?;
        let (rc, nri, fsb): (i64, i64, i64) = (stats.get(0), stats.get(1), stats.get(2));
        let mut w = String::new();
        w.push_str(&format!(
            "INSERT INTO {s}.ducklake_snapshot VALUES ({new_snap}, NOW(), {sv}, {nci}, {});\n",
            nfi + 1
        ));
        w.push_str(&format!(
            "INSERT INTO {s}.ducklake_snapshot_changes VALUES ({new_snap}, 'inserted_into_table:{table_id}', 'dlm-loadtest', NULL, NULL);\n"
        ));
        let rg = if v11 { ", 1" } else { "" };
        w.push_str(&format!(
            "INSERT INTO {s}.ducklake_data_file VALUES ({file_id}, {table_id}, {new_snap}, NULL, NULL, 'commit_{file_id}.parquet', true, 'parquet', 1, 1024, 512, {nri}, NULL, NULL, NULL, NULL{rg});\n"
        ));
        if self.stats_columns > 0 {
            let ex = if v11 { ", true, true" } else { "" };
            let vals: Vec<String> = (1..=self.stats_columns)
                .map(|c| format!("({file_id}, {table_id}, {c}, 8, 1, 0, '-1', '-1', NULL, NULL{ex})"))
                .collect();
            w.push_str(&format!(
                "INSERT INTO {s}.ducklake_file_column_stats VALUES {};\n",
                vals.join(", ")
            ));
        }
        w.push_str(&format!(
            "UPDATE {s}.ducklake_table_stats SET record_count={}, file_size_bytes={}, next_row_id={} WHERE table_id={table_id};\n",
            rc + 1,
            fsb + 1024,
            nri + 1
        ));
        let (ex_cols, ex_set, ex_vals) = if v11 {
            (
                ", new_min_is_exact, new_max_is_exact",
                ", min_is_exact=new_min_is_exact, max_is_exact=new_max_is_exact",
                ", CAST(true AS BOOLEAN), CAST(true AS BOOLEAN)",
            )
        } else {
            ("", "", "")
        };
        let vals: Vec<String> = (1..=self.columns)
            .map(|c| format!("({c}, CAST(false AS BOOLEAN), CAST(false AS BOOLEAN), '0', '1000000000', NULL{ex_vals})"))
            .collect();
        w.push_str(&format!(
            "WITH new_values(cid, new_contains_null, new_contains_nan, new_min, new_max, new_extra_stats{ex_cols}) AS (VALUES {}) UPDATE {s}.ducklake_table_column_stats SET contains_null=new_contains_null, contains_nan=new_contains_nan, min_value=new_min, max_value=new_max, extra_stats=new_extra_stats{ex_set} FROM new_values WHERE table_id={table_id} AND column_id=cid;\n",
            vals.join(", ")
        ));
        w.push_str("COMMIT;");
        if let Err(e) = self.client.batch_execute(&w).await {
            let _ = self.client.batch_execute("ROLLBACK").await;
            return Err(e.into());
        }
        Ok(rows)
    }

    pub async fn sizes(&self) -> Result<Vec<RelSize>> {
        let rows = self
            .client
            .query(
                "SELECT c.relname::text, c.reltuples::bigint, pg_total_relation_size(c.oid) \
                 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relkind = 'r' AND c.relname LIKE 'ducklake_%' \
                 ORDER BY 3 DESC",
                &[&self.schema],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| RelSize {
                table: r.get(0),
                rows: r.get::<_, i64>(1).max(0),
                total_bytes: r.get(2),
            })
            .collect())
    }
}

/// Runs a (possibly multi-statement) query with the simple protocol and
/// counts the rows it returns, so result transfer is part of the timing.
pub async fn run_simple(c: &Client, sql: &str) -> Result<u64> {
    let msgs = c.simple_query(sql).await?;
    Ok(msgs.iter().filter(|m| matches!(m, SimpleQueryMessage::Row(_))).count() as u64)
}

pub fn summarize(name: &str, mut ms: Vec<f64>, rows: u64) -> Timing {
    ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    Timing {
        name: name.to_string(),
        runs: ms.len(),
        min_ms: ms[0],
        p50_ms: ms[ms.len() / 2],
        max_ms: ms[ms.len() - 1],
        rows,
    }
}

async fn time_sql(c: &Client, name: &str, sql: &str, runs: usize) -> Result<Timing> {
    run_simple(c, sql).await?; // warm-up
    let mut ms = Vec::with_capacity(runs);
    let mut rows = 0;
    for _ in 0..runs {
        let t = Instant::now();
        rows = run_simple(c, sql).await?;
        ms.push(t.elapsed().as_secs_f64() * 1e3);
    }
    Ok(summarize(name, ms, rows))
}

/// Value of `c0` that lies inside exactly one live file of `table_id`.
pub async fn probe_value(c: &Client, schema: &str, table_id: i64) -> Result<i64> {
    let row = c
        .query_one(
            &format!(
                "SELECT s.min_value::BIGINT FROM {schema}.ducklake_data_file d JOIN {schema}.ducklake_file_column_stats s \
                 ON s.data_file_id = d.data_file_id AND s.column_id = 1 \
                 WHERE d.table_id = $1 AND d.end_snapshot IS NULL AND d.path LIKE 'f%' ORDER BY d.data_file_id DESC LIMIT 1"
            ),
            &[&table_id],
        )
        .await?;
    Ok(row.get::<_, i64>(0) + C0_STRIDE / 2)
}

pub async fn measure(
    ctx: &Ctx<'_>,
    probe_tables: &[(String, i64)],
    runs: usize,
    with_indexes: bool,
) -> Result<Measured> {
    let c = ctx.client;
    let snap = ctx.latest_snapshot().await?;
    let mut timings = vec![
        time_sql(c, "latest_snapshot", &ctx.latest_snapshot_query(), runs).await?,
        time_sql(c, "commit_read", &ctx.commit_read_query(snap), runs).await?,
    ];
    let [schemas, tables] = ctx.catalog_load_queries(snap);
    timings.push(time_sql(c, "catalog_load_schemas", &schemas, runs).await?);
    timings.push(time_sql(c, "catalog_load_tables_approx", &tables, runs).await?);
    for (label, tid) in probe_tables {
        if ctx.stats_columns > 0 {
            let x = probe_value(c, ctx.schema, *tid).await?;
            let t = time_sql(
                c,
                &format!("file_list_pruned[{label}]"),
                &ctx.file_list_query(*tid, snap, Some(x)),
                runs,
            )
            .await?;
            anyhow::ensure!(
                t.rows == 1,
                "pruned file list for table {tid} returned {} rows, expected 1",
                t.rows
            );
            timings.push(t);
        }
        timings.push(
            time_sql(
                c,
                &format!("file_list_all[{label}]"),
                &ctx.file_list_query(*tid, snap, None),
                runs,
            )
            .await?,
        );
    }
    // Commits mutate the catalog; run them last.
    let (_, commit_table) = probe_tables.first().cloned().unwrap_or(("t1".into(), 1));
    ctx.commit_one_file(commit_table).await?; // warm-up
    let mut ms = Vec::with_capacity(runs);
    let mut rows = 0;
    for _ in 0..runs {
        let t = Instant::now();
        rows = ctx.commit_one_file(commit_table).await?;
        ms.push(t.elapsed().as_secs_f64() * 1e3);
    }
    timings.push(summarize("commit_one_file", ms, rows));
    let _ = ROWS_PER_FILE;
    Ok(Measured {
        with_indexes,
        timings,
        sizes: ctx.sizes().await?,
    })
}
