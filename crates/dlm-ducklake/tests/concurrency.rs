//! Concurrent writers on one catalog.
//!
//! Postgres: migrator commits serialise on `pg_advisory_xact_lock`, so two
//! racing applies both commit with distinct snapshot ids; a writer that
//! ignores the lock (the DuckDB extension) and takes the next snapshot id
//! first makes the snapshot-row insert fail, and apply rolls back,
//! re-reads and retries. SQLite: one writer at a time (`BEGIN IMMEDIATE`);
//! the second waits on the busy timeout and then reads the new latest
//! snapshot, so no retry is needed.
//!
//! The SQLite backend blocks its thread while it waits, hence the
//! multi-threaded runtimes.

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use common::*;
use dlm_ducklake::backend::SqlValue;
use dlm_ducklake::backend::postgres::ADVISORY_LOCK_KEY;
use dlm_ducklake::{ApplyReport, CatalogConfig, CatalogConnection, apply};
use dlm_model::plan::MigrationPlan;
use dlm_model::schema::DataType;

/// A plan creating `main.<name>` with `n` snapshots of one file each.
fn table_history(data: &std::path::Path, src: &std::path::Path, name: &str, n: u64) -> MigrationPlan {
    let root = src.join(name);
    let t = table_plan(
        0,
        "main",
        name,
        &root,
        vec![col(1, "id", DataType::Int64), col(2, "name", DataType::String)],
    );
    let mut snaps = Vec::new();
    for i in 0..n {
        let f = root.join(format!("f{i}.parquet"));
        let footer = simple_file(&f, &[i as i64], true);
        let mut c = change(0, i == 0);
        c.files_added.push(planned_file(&f, footer, BTreeMap::new()));
        snaps.push(snapshot(i, 1_000 + i as i64, vec![c]));
    }
    plan(data, vec![t], snaps)
}

fn spawn_apply(config: CatalogConfig, p: MigrationPlan) -> tokio::task::JoinHandle<ApplyReport> {
    tokio::spawn(async move {
        let mut conn = CatalogConnection::open(config).await.unwrap();
        apply(&p, &mut conn, &StubDeleteWriter, &opts()).await.unwrap()
    })
}

async fn snapshot_ids(config: &CatalogConfig) -> Vec<i64> {
    let mut conn = CatalogConnection::open(config.clone()).await.unwrap();
    rows(
        &mut conn,
        "SELECT snapshot_id FROM {T:ducklake_snapshot} ORDER BY snapshot_id",
    )
    .await
    .into_iter()
    .map(|r| r[0].parse().unwrap())
    .collect()
}

/// A row for the next snapshot id, as a writer outside the migrator
/// would insert it (copying the latest counters).
const FOREIGN_SNAPSHOT: &str = "INSERT INTO {T:ducklake_snapshot} \
     (snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) \
     SELECT snapshot_id + 1, snapshot_time, schema_version, next_catalog_id, next_file_id \
     FROM {T:ducklake_snapshot} WHERE snapshot_id = (SELECT max(snapshot_id) FROM {T:ducklake_snapshot})";

/// `config` with a unique `application_name`, to find its session in
/// `pg_stat_activity`.
fn tagged(config: &CatalogConfig) -> (CatalogConfig, String) {
    let app = format!("dlm_{}", uuid::Uuid::new_v4().simple());
    let dlm_ducklake::CatalogUrl::Postgres { dsn } = &config.url else {
        unreachable!()
    };
    let mut tagged = config.clone();
    tagged.url = dlm_ducklake::CatalogUrl::Postgres {
        dsn: format!("{dsn} application_name={app}"),
    };
    (tagged, app)
}

/// Wait until the session named `app` of this database waits on a lock of
/// `wait_event` (`advisory`, `transactionid`), i.e. apply reached it.
async fn wait_for_lock_wait(config: &CatalogConfig, app: &str, wait_event: &str) {
    let mut probe = config.open_backend().await.unwrap();
    for _ in 0..400 {
        let rows = probe
            .query(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                 AND application_name = $1 AND wait_event_type = 'Lock' AND wait_event = $2",
                &[SqlValue::Text(app.into()), SqlValue::Text(wait_event.into())],
            )
            .await
            .unwrap();
        if rows[0][0].as_i64() == Some(1) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no session started waiting on a {wait_event} lock");
}

async fn racing_applies(backend: Backend) {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(backend, dir.path(), &data).await else {
        return;
    };
    let a = spawn_apply(config.clone(), table_history(&data, &src, "a", 4));
    let b = spawn_apply(config.clone(), table_history(&data, &src, "b", 4));
    let (ra, rb) = (a.await.unwrap(), b.await.unwrap());
    assert_eq!(ra.committed.len(), 4);
    assert_eq!(rb.committed.len(), 4);
    let mut ids: Vec<i64> = ra
        .committed
        .iter()
        .chain(&rb.committed)
        .map(|c| c.snapshot_id)
        .collect();
    ids.sort();
    ids.dedup();
    assert_eq!(ids, (1..=8).collect::<Vec<_>>(), "{ra:?} {rb:?}");
    assert_eq!(snapshot_ids(&config).await, (0..=8).collect::<Vec<_>>());
    // Each table's history stays in order and the id counters stay unique.
    let mut conn = CatalogConnection::open(config.clone()).await.unwrap();
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT count(DISTINCT data_file_id) || '/' || count(*) FROM {T:ducklake_data_file}"
        )
        .await,
        "8/8"
    );
    assert_eq!(
        scalar(&mut conn, "SELECT count(DISTINCT table_id) FROM {T:ducklake_table}").await,
        "2"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_applies_postgres() {
    racing_applies(Backend::Postgres).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_applies_sqlite() {
    racing_applies(Backend::Sqlite).await;
}

/// Apply waits while another session holds the advisory lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postgres_waits_for_advisory_lock() {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(Backend::Postgres, dir.path(), &data).await else {
        return;
    };
    let mut holder = config.open_backend().await.unwrap();
    holder.begin().await.unwrap();
    holder
        .query(
            "SELECT pg_advisory_xact_lock($1)::text",
            &[SqlValue::Int(ADVISORY_LOCK_KEY)],
        )
        .await
        .unwrap();
    let (apply_config, app) = tagged(&config);
    let task = spawn_apply(apply_config, table_history(&data, &src, "a", 2));
    wait_for_lock_wait(&config, &app, "advisory").await;
    assert!(!task.is_finished(), "apply did not wait for the advisory lock");
    assert_eq!(snapshot_ids(&config).await, vec![0]);
    holder.commit().await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.committed.len(), 2);
    assert_eq!(snapshot_ids(&config).await, vec![0, 1, 2]);
}

/// A writer that ignores the advisory lock takes the next snapshot id
/// first: the snapshot-row insert waits on its uncommitted row, fails on
/// the primary key once it commits, and apply retries with the next id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postgres_retries_snapshot_id_conflict() {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(Backend::Postgres, dir.path(), &data).await else {
        return;
    };
    let mut foreign = config.open_backend().await.unwrap();
    foreign.begin().await.unwrap();
    foreign.execute(FOREIGN_SNAPSHOT, &[]).await.unwrap();
    let (apply_config, app) = tagged(&config);
    let task = spawn_apply(apply_config, table_history(&data, &src, "a", 2));
    // Apply has read the latest committed snapshot (0) and its insert of
    // snapshot 1 waits on the foreign transaction's row.
    wait_for_lock_wait(&config, &app, "transactionid").await;
    assert!(!task.is_finished());
    foreign.commit().await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .unwrap()
        .unwrap();
    assert!(report.retries >= 1, "{report:?}");
    assert_eq!(
        report.committed.iter().map(|c| c.snapshot_id).collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert_eq!(snapshot_ids(&config).await, vec![0, 1, 2, 3]);
}

/// SQLite: a second writer waits for the first one's write lock, then
/// allocates after the snapshot that writer committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_single_writer_waits() {
    let (dir, data, src) = tmp();
    let Some(config) = fresh_catalog(Backend::Sqlite, dir.path(), &data).await else {
        return;
    };
    let mut foreign = config.open_backend().await.unwrap();
    foreign.begin().await.unwrap(); // BEGIN IMMEDIATE: the write lock
    foreign.execute(FOREIGN_SNAPSHOT, &[]).await.unwrap();
    let task = spawn_apply(config.clone(), table_history(&data, &src, "a", 2));
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(!task.is_finished(), "apply did not wait for the SQLite write lock");
    // Readers still see the last committed state.
    assert_eq!(snapshot_ids(&config).await, vec![0]);
    foreign.commit().await.unwrap();
    let report = tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.retries, 0, "{report:?}");
    assert_eq!(
        report.committed.iter().map(|c| c.snapshot_id).collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert_eq!(snapshot_ids(&config).await, vec![0, 1, 2, 3]);
}
