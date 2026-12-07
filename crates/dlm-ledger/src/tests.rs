use super::*;
use dlm_model::caps::CatalogCaps;
use dlm_model::ids::ObjectUrl;
use dlm_model::plan::PlanReport;
use dlm_model::spec::SpecVersion;

fn plan() -> MigrationPlan {
    MigrationPlan {
        plan_id: uuid::Uuid::new_v4(),
        created_at: TimestampMicros(1),
        tool_version: "test".into(),
        spec: SpecVersion::V1_1,
        caps: CatalogCaps::default(),
        data_path: ObjectUrl::parse("/tmp/lake/").unwrap(),
        tables: vec![],
        snapshots: vec![],
        report: PlanReport::default(),
        catalog_options: Default::default(),
    }
}

async fn exercise(mut l: Ledger) {
    assert_eq!(l.schema_version().await.unwrap(), SCHEMA_VERSION);

    // Plans.
    let p = plan();
    let id = p.plan_id.to_string();
    let t1 = serde_json::json!({"t": "ok"});
    l.save_plan(&p, Some("run-1"), PlanStatus::Planned, Some(&t1), None)
        .await
        .unwrap();
    let back = l.load_plan(&id).await.unwrap().unwrap();
    assert_eq!(back.plan, p);
    assert_eq!(back.status, PlanStatus::Planned);
    assert_eq!(back.tier1, Some(t1));
    l.set_plan_status(&id, PlanStatus::Applied).await.unwrap();
    let latest = l.latest_plan(&[PlanStatus::Applied]).await.unwrap().unwrap();
    assert_eq!(latest.plan_id, id);
    assert!(l.latest_plan(&[PlanStatus::Blocked]).await.unwrap().is_none());
    assert!(l.set_plan_status("nope", PlanStatus::Applied).await.is_err());
    // Saving again replaces.
    l.save_plan(&p, Some("run-2"), PlanStatus::Applying, None, None)
        .await
        .unwrap();
    assert_eq!(l.load_plan(&id).await.unwrap().unwrap().status, PlanStatus::Applying);
    assert_eq!(l.list_plans().await.unwrap().len(), 1);

    // Runs.
    l.start_run("run-2", Some(&id), "apply").await.unwrap();
    l.finish_run("run-2", "ok", Some("2 snapshots")).await.unwrap();
    let runs = l.list_runs(10).await.unwrap();
    assert_eq!(runs[0].status, "ok");
    assert!(runs[0].finished_at.is_some());

    // Files: owner is kept on re-record unless it was `source`.
    let f = FileRecord {
        path: "file:///tmp/t/a.parquet".into(),
        table: "main.t".into(),
        kind: FileKind::Data,
        size: 10,
        etag: None,
        source_format: Some(SourceFormat::Iceberg),
        ducklake_file_id: None,
        owner: Owner::Shared,
        plan_id: Some(id.clone()),
    };
    let d = FileRecord {
        path: "file:///tmp/lake/__dlm_deletes/x.parquet".into(),
        kind: FileKind::Delete,
        ducklake_file_id: Some(7),
        owner: Owner::Ducklake,
        ..f.clone()
    };
    l.record_files(&[f.clone(), d.clone()]).await.unwrap();
    assert_eq!(l.set_owner("main.t", Owner::Shared, Owner::Ducklake).await.unwrap(), 1);
    let again = FileRecord {
        ducklake_file_id: Some(3),
        ..f.clone()
    };
    l.record_files(&[again]).await.unwrap();
    let files = l.list_files(Some("main.t")).await.unwrap();
    assert_eq!(files.len(), 2);
    let data = files.iter().find(|x| x.kind == FileKind::Data).unwrap();
    assert_eq!(data.owner, Owner::Ducklake, "cutover's flip survives a re-record");
    assert_eq!(data.ducklake_file_id, Some(3));
    assert_eq!(data.source_format, Some(SourceFormat::Iceberg));

    // Refs, dropped history, source ids, watermark.
    l.record_refs(&[
        SourceRefRecord {
            table: "main.t".into(),
            ref_name: "main".into(),
            kind: RefKind::Main,
            source_id: "5".into(),
            ducklake_snapshot_id: Some(1),
            status: RefStatus::Mapped,
            detail: None,
        },
        SourceRefRecord {
            table: "main.t".into(),
            ref_name: "dev".into(),
            kind: RefKind::Branch,
            source_id: "4".into(),
            ducklake_snapshot_id: None,
            status: RefStatus::Dropped,
            detail: Some("branches need DuckLake 2.0".into()),
        },
    ])
    .await
    .unwrap();
    let refs = l.list_refs(None).await.unwrap();
    assert_eq!(refs.len(), 2);
    assert_eq!(refs[0].ref_name, "dev");
    assert_eq!(refs[0].status, RefStatus::Dropped);
    assert_eq!(refs[1].ducklake_snapshot_id, Some(1));
    l.record_dropped(&[DroppedRecord {
        table: "main.t".into(),
        source_id: "3".into(),
        reason: "rolled back".into(),
    }])
    .await
    .unwrap();
    assert_eq!(l.list_dropped(Some("main.t")).await.unwrap().len(), 1);
    let sid = SourceIdRecord {
        table: "main.t".into(),
        source_id: "5".into(),
        ducklake_snapshot_id: 1,
        plan_id: id.clone(),
        ordinal: 0,
    };
    l.record_source_ids(std::slice::from_ref(&sid)).await.unwrap();
    l.record_source_ids(std::slice::from_ref(&sid)).await.unwrap();
    assert_eq!(l.source_ids("main.t").await.unwrap(), vec![sid]);
    l.set_watermark("main.t", "5", Some(TimestampMicros(42))).await.unwrap();
    l.set_watermark("main.t", "6", None).await.unwrap();
    let w = l.watermark("main.t").await.unwrap().unwrap();
    assert_eq!(w.source_id, "6");
    assert_eq!(w.committed_at, None);

    // Field ids are stable across calls and grow for new paths.
    let a = l
        .allocate_field_ids("file:///t/", &["a".into(), "b".into()])
        .await
        .unwrap();
    let b = l
        .allocate_field_ids("file:///t/", &["c".into(), "a".into()])
        .await
        .unwrap();
    assert_eq!(a["a"], b["a"]);
    assert_eq!(b["c"], 3);
    let other = l.allocate_field_ids("file:///u/", &["c".into()]).await.unwrap();
    assert_eq!(other["c"], 1);

    // Validation.
    let v = ValidationRecord {
        run_id: "run-2".into(),
        table: "main.t".into(),
        validated_at: TimestampMicros(100),
        passed: true,
        source_watermark: Some("6".into()),
        source_committed_at: None,
        report: serde_json::json!({"table": "main.t"}),
    };
    l.save_validation(&v).await.unwrap();
    let newer = ValidationRecord {
        run_id: "run-3".into(),
        validated_at: TimestampMicros(200),
        passed: false,
        ..v.clone()
    };
    l.save_validation(&newer).await.unwrap();
    assert_eq!(l.latest_validation("main.t").await.unwrap().unwrap(), newer);

    let s = l.summary().await.unwrap();
    assert_eq!(s.plans_by_status.get("applying"), Some(&1));
    assert_eq!(s.files_by_owner.get("ducklake"), Some(&2));
    assert_eq!(s.tables.len(), 1);
    assert_eq!(s.tables[0].last_validation_passed, Some(false));
    assert_eq!(s.tables[0].watermark.as_deref(), Some("6"));
}

#[tokio::test]
async fn sqlite_ledger_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cat.db");
    let cfg = CatalogConfig::parse(&format!("sqlite:{}", path.display()), None).unwrap();
    let l = Ledger::open(&cfg, None).await.unwrap();
    assert_eq!(l.table("plan"), "\"dlm_plan\"");
    exercise(l).await;
    // Re-opening is idempotent and keeps the data.
    let mut l = Ledger::open(&cfg, None).await.unwrap();
    assert_eq!(l.list_plans().await.unwrap().len(), 1);
}

#[tokio::test]
async fn refuses_newer_schema() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cat.db");
    let cfg = CatalogConfig::parse(&format!("sqlite:{}", path.display()), None).unwrap();
    let mut l = Ledger::open(&cfg, None).await.unwrap();
    l.exec("UPDATE {L:meta} SET value = '99' WHERE key = 'schema_version'", &[])
        .await
        .unwrap();
    let err = Ledger::open(&cfg, None).await.unwrap_err().to_string();
    assert!(err.contains("newer"), "{err}");
}

#[tokio::test]
async fn postgres_ledger_round_trips() {
    let Ok(dsn) = std::env::var("DLM_TEST_PG") else {
        eprintln!("DLM_TEST_PG not set; skipping");
        return;
    };
    let schema = format!("dlm_test_{}", uuid::Uuid::new_v4().simple());
    let cfg = CatalogConfig::parse(&format!("postgres:{dsn}"), None).unwrap();
    let l = Ledger::open(&cfg, Some(&schema)).await.unwrap();
    assert_eq!(l.table("plan"), format!("\"{schema}\".\"plan\""));
    exercise(l).await;
    let l = Ledger::open(&cfg, Some(&schema)).await.unwrap();
    drop(l);
    let (client, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(conn);
    client
        .batch_execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
}
