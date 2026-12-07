//! Tier 2: catalog invariants, checked with SQL directly on the catalog
//! database after the commit. Table and column names follow
//! duckdb/ducklake (v2.0-cyanoptera) `src/storage/ducklake_metadata_manager.cpp`
//! (`GetCreateTableStatements`).
//!
//! "Live" means `end_snapshot IS NULL`, i.e. visible at the latest snapshot.

use crate::catalog::{Catalog, as_bool, as_i64, as_i128, quote_ident, quote_str};
use crate::report::{Check, Tier, TierReport};
use dlm_model::Result;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// What the caller expects of one migrated table.
#[derive(Debug, Clone, Default)]
pub struct TableExpectation {
    pub schema: String,
    pub table: String,
    /// Live row count from the source reader (records minus deleted rows).
    /// `None` skips the count check (reported as a warning).
    pub expected_live_rows: Option<u64>,
    /// Field ids that must be present as (possibly ended) column rows so
    /// GetNextColumnId stays above them (`TablePlan::reserved_columns` plus
    /// live columns).
    pub reserved_column_ids: Vec<i64>,
}

impl TableExpectation {
    pub fn name(&self) -> String {
        format!("{}.{}", self.schema, self.table)
    }
}

#[derive(Debug, Clone)]
pub struct Tier2Options {
    /// Postgres schema holding the `ducklake_*` tables (METADATA_SCHEMA).
    pub metadata_schema: Option<String>,
    /// When true (default, the design's rule), a name map that does not bind
    /// a live leaf column fails the check. When false, unbound *nullable*
    /// leaves are warnings: files written before a column was added
    /// legitimately lack it and DuckLake reads NULL (or initial_default).
    pub strict_name_maps: bool,
}

impl Default for Tier2Options {
    fn default() -> Self {
        Tier2Options {
            metadata_schema: None,
            strict_name_maps: true,
        }
    }
}

/// Run every tier 2 check against the catalog at `catalog_url`. Returns
/// one report per expected table (keyed `schema.table`); catalog-wide checks
/// (id counters) are repeated in each.
pub async fn check_catalog(
    catalog_url: &str,
    tables: &[TableExpectation],
    opts: &Tier2Options,
) -> BTreeMap<String, TierReport> {
    let cat = match Catalog::connect(catalog_url, opts.metadata_schema.as_deref()).await {
        Ok(c) => c,
        Err(e) => {
            return tables
                .iter()
                .map(|t| (t.name(), TierReport::error(Tier::CatalogInvariants, e.to_string())))
                .collect();
        }
    };
    check_catalog_with(&cat, tables, opts).await
}

pub async fn check_catalog_with(
    cat: &Catalog,
    tables: &[TableExpectation],
    opts: &Tier2Options,
) -> BTreeMap<String, TierReport> {
    let global = match global_checks(cat).await {
        Ok(c) => c,
        Err(e) => {
            return tables
                .iter()
                .map(|t| (t.name(), TierReport::error(Tier::CatalogInvariants, e.to_string())))
                .collect();
        }
    };
    let mut out = BTreeMap::new();
    for t in tables {
        let r = match table_checks(cat, t, opts).await {
            Ok(mut checks) => {
                let mut all = global.clone();
                all.append(&mut checks);
                TierReport::from_checks(Tier::CatalogInvariants, all)
            }
            Err(e) => TierReport::error(Tier::CatalogInvariants, e.to_string()),
        };
        out.insert(t.name(), r);
    }
    out
}

async fn max_of(cat: &Catalog, present: &BTreeSet<String>, table: &str, col: &str) -> Result<Option<i64>> {
    if !present.contains(table) {
        return Ok(None);
    }
    let rows = cat.query(&format!("SELECT MAX({col}) FROM {}", cat.t(table))).await?;
    Ok(rows.first().and_then(|r| as_i64(&r[0])))
}

/// next_catalog_id / next_file_id of the latest snapshot exceed every id
/// in use. Allocation sources: ducklake_transaction.cpp (partition, sort,
/// table, view from next_catalog_id; data and delete files from
/// next_file_id), ducklake_transaction_state.cpp (schema and macro from
/// next_catalog_id; *mapping ids from next_file_id* in GetNewNameMaps).
async fn global_checks(cat: &Catalog) -> Result<Vec<Check>> {
    let present: BTreeSet<String> = cat.tables().await?.into_iter().collect();
    let snap = cat
        .query(&format!(
            "SELECT snapshot_id, next_catalog_id, next_file_id FROM {} ORDER BY snapshot_id DESC LIMIT 1",
            cat.t("ducklake_snapshot")
        ))
        .await?;
    let Some(snap) = snap.first() else {
        return Ok(vec![Check::fail("next_ids", "catalog has no snapshot")]);
    };
    let (sid, next_cat, next_file) = (as_i64(&snap[0]), as_i64(&snap[1]), as_i64(&snap[2]));
    let mut v = vec![];
    let cat_ids = [
        ("ducklake_schema", "schema_id"),
        ("ducklake_table", "table_id"),
        ("ducklake_view", "view_id"),
        ("ducklake_partition_info", "partition_id"),
        ("ducklake_sort_info", "sort_id"),
        ("ducklake_macro", "macro_id"),
    ];
    for (t, c) in cat_ids {
        if let Some(m) = max_of(cat, &present, t, c).await?
            && next_cat.is_none_or(|n| m >= n)
        {
            v.push(format!("{t}.{c} max {m} >= next_catalog_id {next_cat:?}"));
        }
    }
    let file_ids = [
        ("ducklake_data_file", "data_file_id"),
        ("ducklake_delete_file", "delete_file_id"),
        ("ducklake_column_mapping", "mapping_id"),
    ];
    for (t, c) in file_ids {
        if let Some(m) = max_of(cat, &present, t, c).await?
            && next_file.is_none_or(|n| m >= n)
        {
            v.push(format!("{t}.{c} max {m} >= next_file_id {next_file:?}"));
        }
    }
    Ok(vec![Check::from_violations(
        "next_ids",
        format!(
            "latest snapshot {} next_catalog_id {} and next_file_id {} exceed every used id",
            sid.unwrap_or(-1),
            next_cat.unwrap_or(-1),
            next_file.unwrap_or(-1)
        ),
        v,
    )])
}

async fn table_checks(cat: &Catalog, exp: &TableExpectation, opts: &Tier2Options) -> Result<Vec<Check>> {
    let present: BTreeSet<String> = cat.tables().await?.into_iter().collect();
    let rows = cat
        .query(&format!(
            "SELECT t.table_id, t.path, t.path_is_relative, s.path, s.path_is_relative \
             FROM {} t JOIN {} s ON s.schema_id = t.schema_id AND s.end_snapshot IS NULL \
             WHERE t.end_snapshot IS NULL AND s.schema_name = {} AND t.table_name = {}",
            cat.t("ducklake_table"),
            cat.t("ducklake_schema"),
            quote_str(&exp.schema),
            quote_str(&exp.table)
        ))
        .await?;
    let row = match rows.as_slice() {
        [] => {
            return Ok(vec![Check::fail(
                "table_exists",
                format!("no live table {}", exp.name()),
            )]);
        }
        [r] => r,
        _ => {
            return Ok(vec![Check::fail(
                "table_exists",
                format!("{} live tables named {}", rows.len(), exp.name()),
            )]);
        }
    };
    let Some(table_id) = as_i64(&row[0]) else {
        return Ok(vec![Check::fail("table_exists", "table_id is NULL")]);
    };
    let mut checks = vec![Check::pass("table_exists", format!("table_id {table_id}"))];

    checks.push(live_count(cat, &present, table_id, exp).await?);
    checks.extend(column_checks(cat, &present, table_id, exp).await?);
    if present.contains("ducklake_column_mapping") && present.contains("ducklake_name_mapping") {
        checks.extend(name_map_checks(cat, table_id, opts).await?);
    }
    checks.push(path_check(cat, table_id, row).await?);
    checks.extend(row_id_checks(cat, &present, table_id).await?);
    Ok(checks)
}

/// Live rows as DuckLake counts them (ducklake_metadata_manager.cpp
/// `GetNetDataFileRowCountSql` + `GetNetInlinedRowCountSql`):
/// sum(record_count) of live files − sum(delete_count) of live delete files
/// on live files − inlined file deletions (`ducklake_inlined_delete_<id>`,
/// rows of live files) + live inlined rows (`_ducklake_end_snapshot IS
/// NULL`; `end_snapshot` before the 1.1 rename) in every inlined data table
/// listed for the table in `ducklake_inlined_data_tables`. The migrator
/// never inlines, but DuckDB writes to a migrated catalog may.
async fn live_count(cat: &Catalog, present: &BTreeSet<String>, table_id: i64, exp: &TableExpectation) -> Result<Check> {
    let rec = cat
        .query(&format!(
            "SELECT COALESCE(SUM(record_count), 0), COUNT(*) FROM {} WHERE table_id = {table_id} AND end_snapshot IS NULL",
            cat.t("ducklake_data_file")
        ))
        .await?;
    // Delete files count only when their data file is live too.
    let del = cat
        .query(&format!(
            "SELECT COALESCE(SUM(d.delete_count), 0) FROM {} d JOIN {} f ON f.data_file_id = d.data_file_id \
             WHERE d.table_id = {table_id} AND d.end_snapshot IS NULL AND f.end_snapshot IS NULL",
            cat.t("ducklake_delete_file"),
            cat.t("ducklake_data_file")
        ))
        .await?;
    let records = rec.first().and_then(|r| as_i128(&r[0])).unwrap_or(0);
    let files = rec.first().and_then(|r| as_i64(&r[1])).unwrap_or(0);
    let deletes = del.first().and_then(|r| as_i128(&r[0])).unwrap_or(0);

    // ducklake_metadata_manager.cpp InlinedFileDeletionTableName.
    let inlined_delete_table = format!("ducklake_inlined_delete_{table_id}");
    let inlined_deletes = if present.contains(&inlined_delete_table) {
        let r = cat
            .query(&format!(
                "SELECT COUNT(*) FROM {} del JOIN {} f ON del.file_id = f.data_file_id \
                 WHERE f.table_id = {table_id} AND f.end_snapshot IS NULL",
                cat.t(&quote_ident(&inlined_delete_table)),
                cat.t("ducklake_data_file")
            ))
            .await?;
        r.first().and_then(|r| as_i128(&r[0])).unwrap_or(0)
    } else {
        0
    };

    let mut inlined_rows = 0i128;
    let mut inlined_tables = 0usize;
    if present.contains("ducklake_inlined_data_tables") {
        let names = cat
            .query(&format!(
                "SELECT DISTINCT table_name FROM {} WHERE table_id = {table_id}",
                cat.t("ducklake_inlined_data_tables")
            ))
            .await?;
        for name in names.into_iter().filter_map(|r| r.into_iter().next().flatten()) {
            let qualified = cat.t(&quote_ident(&name));
            // A table may be listed before it is created (or after it was
            // dropped by a flush in some versions): skip missing ones.
            if !present.contains(&name) {
                continue;
            }
            let mut counted = None;
            for end_col in ["_ducklake_end_snapshot", "end_snapshot"] {
                if let Ok(r) = cat
                    .query(&format!("SELECT COUNT(*) FROM {qualified} WHERE {end_col} IS NULL"))
                    .await
                {
                    counted = r.first().and_then(|r| as_i128(&r[0]));
                    break;
                }
            }
            let n = counted.ok_or_else(|| {
                dlm_model::DlmError::Validation(format!("inlined data table {name} has no end_snapshot column"))
            })?;
            inlined_rows += n;
            inlined_tables += 1;
        }
    }

    let live = records - deletes - inlined_deletes + inlined_rows;
    let mut detail = format!("{files} live file(s): {records} records - {deletes} deleted");
    if inlined_deletes > 0 {
        detail.push_str(&format!(" - {inlined_deletes} inlined deletions"));
    }
    if inlined_tables > 0 {
        detail.push_str(&format!(
            " + {inlined_rows} inlined rows ({inlined_tables} inlined table(s))"
        ));
    }
    detail.push_str(&format!(" = {live} live rows"));
    Ok(match exp.expected_live_rows {
        None => {
            let mut c = Check::pass("live_row_count", format!("{detail}; no expected count given"));
            c.warning = true;
            c
        }
        Some(e) if e as i128 == live => Check::pass("live_row_count", detail),
        Some(e) => Check::fail("live_row_count", format!("{detail}, source reader says {e}")),
    })
}

async fn column_checks(
    cat: &Catalog,
    present: &BTreeSet<String>,
    table_id: i64,
    exp: &TableExpectation,
) -> Result<Vec<Check>> {
    let rows = cat
        .query(&format!(
            "SELECT column_id, column_name, end_snapshot FROM {} WHERE table_id = {table_id}",
            cat.t("ducklake_column")
        ))
        .await?;
    let mut all_ids = BTreeSet::new();
    let mut live: HashMap<i64, Vec<String>> = HashMap::new();
    for r in &rows {
        let Some(id) = as_i64(&r[0]) else { continue };
        all_ids.insert(id);
        if r[2].is_none() {
            live.entry(id).or_default().push(r[1].clone().unwrap_or_default());
        }
    }
    let mut dup: Vec<String> = live
        .iter()
        .filter(|(_, n)| n.len() > 1)
        .map(|(id, n)| format!("column_id {id} live {} times ({})", n.len(), n.join(", ")))
        .collect();
    dup.sort();
    let mut out = vec![Check::from_violations(
        "column_ids_unique",
        format!(
            "{} live column row(s), ids unique",
            live.values().map(Vec::len).sum::<usize>()
        ),
        dup,
    )];

    // Every reserved id is present, and the max column id covers ids that
    // appear in file stats (GetNextColumnId takes max over both).
    let max_col = all_ids.iter().next_back().copied();
    let mut v: Vec<String> = exp
        .reserved_column_ids
        .iter()
        .filter(|id| !all_ids.contains(id))
        .map(|id| format!("reserved field id {id} has no ducklake_column row"))
        .collect();
    if let Some(r) = exp.reserved_column_ids.iter().max()
        && max_col.is_none_or(|m| m < *r)
    {
        v.push(format!("max column_id {max_col:?} < max reserved id {r}"));
    }
    if present.contains("ducklake_file_column_stats") {
        let stats = cat
            .query(&format!(
                "SELECT MAX(column_id) FROM {} WHERE table_id = {table_id}",
                cat.t("ducklake_file_column_stats")
            ))
            .await?;
        if let Some(s) = stats.first().and_then(|r| as_i64(&r[0]))
            && max_col.is_none_or(|m| m < s)
        {
            v.push(format!("file stats use column_id {s} above max column_id {max_col:?}"));
        }
    }
    out.push(Check::from_violations(
        "column_ids_cover_reserved",
        format!(
            "max column_id {} covers {} reserved id(s)",
            max_col.map(|m| m.to_string()).unwrap_or("-".into()),
            exp.reserved_column_ids.len()
        ),
        v,
    ));
    Ok(out)
}

/// Every name map used by a live data file binds every live leaf column,
/// binds only columns of this table, and its parent links resolve.
async fn name_map_checks(cat: &Catalog, table_id: i64, opts: &Tier2Options) -> Result<Vec<Check>> {
    let cols = cat
        .query(&format!(
            "SELECT column_id, column_name, parent_column, nulls_allowed, initial_default, end_snapshot FROM {} \
             WHERE table_id = {table_id}",
            cat.t("ducklake_column")
        ))
        .await?;
    struct Col {
        name: String,
        nullable: bool,
        has_default: bool,
    }
    let mut known_ids = BTreeSet::new();
    let mut live: BTreeMap<i64, Col> = BTreeMap::new();
    let mut parents = BTreeSet::new();
    for r in &cols {
        let Some(id) = as_i64(&r[0]) else { continue };
        known_ids.insert(id);
        if r[5].is_none() {
            if let Some(p) = as_i64(&r[2]) {
                parents.insert(p);
            }
            live.insert(
                id,
                Col {
                    name: r[1].clone().unwrap_or_default(),
                    nullable: as_bool(&r[3]).unwrap_or(true),
                    has_default: r[4].as_deref().is_some_and(|d| !d.is_empty() && d != "NULL"),
                },
            );
        }
    }
    let leaves: Vec<i64> = live.keys().filter(|id| !parents.contains(id)).copied().collect();

    let used = cat
        .query(&format!(
            "SELECT mapping_id, COUNT(*) FROM {} WHERE table_id = {table_id} AND end_snapshot IS NULL \
             AND mapping_id IS NOT NULL GROUP BY mapping_id",
            cat.t("ducklake_data_file")
        ))
        .await?;
    if used.is_empty() {
        return Ok(vec![Check::pass(
            "name_maps_bind_live_columns",
            "no live file uses a name map",
        )]);
    }
    let mut fail = vec![];
    let mut warn = vec![];
    for u in &used {
        let Some(mid) = as_i64(&u[0]) else { continue };
        let files = as_i64(&u[1]).unwrap_or(0);
        let head = cat
            .query(&format!(
                "SELECT table_id, type FROM {} WHERE mapping_id = {mid}",
                cat.t("ducklake_column_mapping")
            ))
            .await?;
        match head.as_slice() {
            [] => {
                fail.push(format!(
                    "mapping {mid} (used by {files} file(s)) has no ducklake_column_mapping row"
                ));
                continue;
            }
            [h] => {
                if as_i64(&h[0]) != Some(table_id) {
                    fail.push(format!("mapping {mid} belongs to table {:?}", h[0]));
                }
                if h[1].as_deref() != Some("map_by_name") {
                    fail.push(format!("mapping {mid} has type {:?}, expected map_by_name", h[1]));
                }
            }
            _ => fail.push(format!("mapping {mid} has {} ducklake_column_mapping rows", head.len())),
        }
        let entries = cat
            .query(&format!(
                "SELECT column_id, source_name, target_field_id, parent_column FROM {} WHERE mapping_id = {mid}",
                cat.t("ducklake_name_mapping")
            ))
            .await?;
        let entry_ids: BTreeSet<i64> = entries.iter().filter_map(|e| as_i64(&e[0])).collect();
        let mut bound = BTreeSet::new();
        for e in &entries {
            let target = as_i64(&e[2]);
            match target {
                Some(t) if known_ids.contains(&t) => {
                    bound.insert(t);
                }
                _ => fail.push(format!(
                    "mapping {mid}: '{}' targets field id {:?}, not a column of this table",
                    e[1].as_deref().unwrap_or(""),
                    e[2]
                )),
            }
            if let Some(p) = as_i64(&e[3])
                && !entry_ids.contains(&p)
            {
                fail.push(format!(
                    "mapping {mid}: '{}' has parent_column {p} which is not an entry of the map",
                    e[1].as_deref().unwrap_or("")
                ));
            }
        }
        for leaf in &leaves {
            if bound.contains(leaf) {
                continue;
            }
            let c = &live[leaf];
            let msg = format!(
                "mapping {mid} (used by {files} file(s)) does not bind live column '{}' (column_id {leaf})",
                c.name
            );
            if opts.strict_name_maps || !(c.nullable || c.has_default) {
                fail.push(msg);
            } else {
                warn.push(msg);
            }
        }
    }
    Ok(vec![
        Check::from_violations(
            "name_maps_bind_live_columns",
            format!(
                "{} name map(s) bind all {} live leaf column(s)",
                used.len(),
                leaves.len()
            ),
            fail,
        ),
        Check::warn_from("name_maps_unbound_nullable", "no unbound nullable columns", warn),
    ])
}

/// Live data file paths resolve under the table path or are absolute. The
/// extension resolves `base + path` by plain concatenation
/// (ducklake_metadata_manager.cpp FromRelativePath), so every base must end
/// with `/` and a relative path must not escape it.
async fn path_check(cat: &Catalog, table_id: i64, trow: &[Option<String>]) -> Result<Check> {
    let mut v = vec![];
    let data_path = cat
        .query(&format!(
            "SELECT value FROM {} WHERE key = 'data_path' AND scope IS NULL",
            cat.t("ducklake_metadata")
        ))
        .await
        .ok()
        .and_then(|r| r.into_iter().next())
        .and_then(|r| r.into_iter().next().flatten());
    let (t_path, t_rel, s_path, s_rel) = (
        trow[1].clone().unwrap_or_default(),
        as_bool(&trow[2]).unwrap_or(true),
        trow[3].clone().unwrap_or_default(),
        as_bool(&trow[4]).unwrap_or(true),
    );
    let schema_root = if s_rel {
        data_path.clone().map(|d| d + &s_path)
    } else {
        Some(s_path.clone())
    };
    let table_root = if t_rel {
        schema_root.clone().map(|s| s + &t_path)
    } else {
        Some(t_path.clone())
    };
    for (what, p) in [
        ("data_path", &data_path),
        ("schema path", &schema_root),
        ("table path", &table_root),
    ] {
        if let Some(p) = p
            && !p.ends_with('/')
        {
            v.push(format!(
                "{what} '{p}' has no trailing '/'; relative paths would be concatenated onto it"
            ));
        }
    }
    if t_rel && data_path.is_none() {
        v.push("table path is relative but the catalog has no data_path".to_string());
    }
    let files = cat
        .query(&format!(
            "SELECT data_file_id, path, path_is_relative FROM {} WHERE table_id = {table_id} AND end_snapshot IS NULL",
            cat.t("ducklake_data_file")
        ))
        .await?;
    let mut under_root_abs = 0u64;
    for f in &files {
        let id = f[0].clone().unwrap_or_default();
        let path = f[1].clone().unwrap_or_default();
        let rel = as_bool(&f[2]).unwrap_or(true);
        if path.is_empty() {
            v.push(format!("data file {id}: empty path"));
        } else if rel {
            if is_absolute(&path) {
                v.push(format!(
                    "data file {id}: path '{path}' is marked relative but is absolute"
                ));
            } else if path.split('/').any(|seg| seg == "..") {
                v.push(format!("data file {id}: relative path '{path}' escapes the table root"));
            }
        } else if !is_absolute(&path) {
            v.push(format!(
                "data file {id}: path '{path}' is marked absolute but has no scheme or leading '/'"
            ));
        } else if let Some(root) = &table_root
            && path.starts_with(root.as_str())
        {
            under_root_abs += 1;
        }
    }
    let mut c = Check::from_violations(
        "file_paths_resolve",
        format!(
            "{} live file(s) under table path {}",
            files.len(),
            table_root.as_deref().unwrap_or("?")
        ),
        v,
    );
    if c.passed && under_root_abs > 0 {
        c.warning = true;
        c.detail = format!(
            "{}; {under_root_abs} file(s) under the table root are stored absolute (expected relative)",
            c.detail
        );
    }
    Ok(c)
}

fn is_absolute(p: &str) -> bool {
    p.starts_with('/')
        || p.contains("://")
        || (p.len() > 2 && p.as_bytes()[1] == b':' && p.as_bytes()[0].is_ascii_alphabetic())
}

/// ducklake_table_stats.next_row_id ≥ sum of live record counts, every
/// file's row-id range (live or ended: row ids are never reused) fits below
/// it, and live files' ranges don't overlap. Ended files are left out of the
/// sum and the overlap test because DuckLake compaction keeps row ids.
async fn row_id_checks(cat: &Catalog, present: &BTreeSet<String>, table_id: i64) -> Result<Vec<Check>> {
    if !present.contains("ducklake_table_stats") {
        return Ok(vec![Check::fail("next_row_id", "catalog has no ducklake_table_stats")]);
    }
    let stats = cat
        .query(&format!(
            "SELECT next_row_id, record_count FROM {} WHERE table_id = {table_id}",
            cat.t("ducklake_table_stats")
        ))
        .await?;
    let agg = cat
        .query(&format!(
            "SELECT COALESCE(SUM(CASE WHEN end_snapshot IS NULL THEN record_count ELSE 0 END), 0), \
             MAX(row_id_start + record_count), SUM(CASE WHEN row_id_start IS NULL THEN 1 ELSE 0 END) \
             FROM {} WHERE table_id = {table_id}",
            cat.t("ducklake_data_file")
        ))
        .await?;
    let sum = agg.first().and_then(|r| as_i128(&r[0])).unwrap_or(0);
    let max_end = agg.first().and_then(|r| as_i128(&r[1]));
    let null_starts = agg.first().and_then(|r| as_i64(&r[2])).unwrap_or(0);
    let mut v = vec![];
    let next = match stats.as_slice() {
        [] => {
            v.push("no ducklake_table_stats row".to_string());
            None
        }
        [s] => as_i128(&s[0]),
        _ => {
            v.push(format!("{} ducklake_table_stats rows", stats.len()));
            None
        }
    };
    if let Some(n) = next {
        if n < sum {
            v.push(format!("next_row_id {n} < sum(record_count) of live files {sum}"));
        }
        if let Some(m) = max_end
            && n < m
        {
            v.push(format!("next_row_id {n} < max(row_id_start + record_count) {m}"));
        }
    }
    if null_starts > 0 {
        v.push(format!("{null_starts} data file(s) have NULL row_id_start"));
    }
    // Overlapping row-id ranges would give two rows the same row id.
    let ranges = cat
        .query(&format!(
            "SELECT data_file_id, row_id_start, record_count FROM {} WHERE table_id = {table_id} \
             AND end_snapshot IS NULL AND row_id_start IS NOT NULL ORDER BY row_id_start",
            cat.t("ducklake_data_file")
        ))
        .await?;
    let mut prev: Option<(String, i128)> = None;
    for r in &ranges {
        let (Some(start), Some(n)) = (as_i128(&r[1]), as_i128(&r[2])) else {
            continue;
        };
        let id = r[0].clone().unwrap_or_default();
        if let Some((pid, pend)) = &prev
            && start < *pend
        {
            v.push(format!(
                "data file {id} row ids start at {start}, inside file {pid}'s range ending {pend}"
            ));
        }
        if prev.as_ref().is_none_or(|(_, e)| start + n > *e) {
            prev = Some((id, start + n));
        }
    }
    Ok(vec![Check::from_violations(
        "next_row_id",
        format!(
            "next_row_id {} >= sum(record_count) {sum}",
            next.map(|n| n.to_string()).unwrap_or("-".into())
        ),
        v,
    )])
}
