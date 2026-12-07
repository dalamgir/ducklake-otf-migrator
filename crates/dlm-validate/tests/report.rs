use dlm_model::ids::TimestampMicros;
use dlm_validate::report::*;
use dlm_validate::tier3::single_reader_verified;

fn parity(reader: &str, mismatches: Vec<Mismatch>) -> ParityResult {
    ParityResult {
        reader: reader.into(),
        columns: vec!["id".into()],
        excluded_source_columns: vec![],
        schema_issues: vec![],
        partitions: vec![PartitionParity {
            label: "p=1".into(),
            predicate: Some("p = 1".into()),
            lake_rows: Some("10".into()),
            mismatches,
        }],
        sample: None,
    }
}

fn passing_table(name: &str) -> TableReport {
    let mut t = TableReport::new(name);
    t.set_tier(TierReport::from_checks(
        Tier::PlanInvariants,
        vec![Check::pass("a", "ok")],
    ));
    t.set_tier(TierReport::from_checks(
        Tier::CatalogInvariants,
        vec![Check::pass("b", "ok")],
    ));
    let mut t3 = TierReport::from_checks(Tier::Parity, vec![]);
    t3.parity.push(parity("iceberg_scan", vec![]));
    t3.recompute();
    t.set_tier(t3);
    t
}

#[test]
fn table_passes_only_when_all_tiers_pass() {
    let t = passing_table("s.t");
    assert!(t.passed);
    // Tier 4 not applicable keeps the pass; an error does not.
    let mut t4 = t.clone();
    t4.set_tier(TierReport::not_applicable(Tier::TimeTravel, "latest only"));
    assert!(t4.passed);
    t4.set_tier(TierReport::error(Tier::TimeTravel, "milestone 3"));
    assert!(!t4.passed);
    // A tier that never ran fails the table.
    let mut missing = TableReport::new("s.u");
    missing.set_tier(TierReport::from_checks(Tier::PlanInvariants, vec![]));
    assert!(!missing.passed);
    // A warning does not fail; a failed check does.
    let mut w = t.clone();
    let mut c = Check::warn_from("x", "ok", vec!["careful".into()]);
    assert!(c.passed && c.warning);
    w.set_tier(TierReport::from_checks(Tier::CatalogInvariants, vec![c.clone()]));
    assert!(w.passed);
    c.passed = false;
    w.set_tier(TierReport::from_checks(Tier::CatalogInvariants, vec![c]));
    assert!(!w.passed);
    // A parity mismatch fails tier 3.
    let mut p = t.clone();
    let mut t3 = TierReport::from_checks(Tier::Parity, vec![]);
    t3.parity.push(parity(
        "delta_scan",
        vec![Mismatch {
            metric: "count".into(),
            column: None,
            ducklake: Some("10".into()),
            source: Some("11".into()),
        }],
    ));
    t3.recompute();
    assert_eq!(t3.status, TierStatus::Failed);
    p.set_tier(t3);
    assert!(!p.passed);
}

#[test]
fn violations_are_capped() {
    let v: Vec<String> = (0..80).map(|i| format!("v{i}")).collect();
    let c = Check::from_violations("x", "ok", v);
    assert!(!c.passed);
    assert_eq!(c.violations.len(), MAX_VIOLATIONS);
    assert_eq!(c.omitted_violations, 30);
    assert_eq!(c.detail, "80 violation(s)");
}

#[test]
fn json_round_trip_and_markdown() {
    let mut rep = ValidationReport::new(uuid::Uuid::nil());
    let mut ok = passing_table("lake.good");
    ok.source_watermark = Some("snap-42".into());
    rep.tables.push(ok);
    let mut bad = passing_table("lake.bad|pipe");
    bad.single_reader_verified = true;
    bad.set_tier(TierReport::from_checks(
        Tier::CatalogInvariants,
        vec![Check::from_violations(
            "next_row_id",
            "ok",
            vec!["next_row_id 1 < 2".into()],
        )],
    ));
    let mut t3 = TierReport::from_checks(Tier::Parity, vec![]);
    t3.parity.push(parity(
        "reference_reader:hudi",
        vec![Mismatch {
            metric: "max".into(),
            column: Some("x".into()),
            ducklake: Some("3".into()),
            source: None,
        }],
    ));
    t3.recompute();
    bad.set_tier(t3);
    rep.tables.push(bad);
    assert!(!rep.passed());

    let json = rep.to_json().unwrap();
    let back = ValidationReport::from_json(&json).unwrap();
    assert_eq!(back, rep);
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(v["tables"][1]["tier2"]["status"]["status"], "failed");
    assert_eq!(
        v["tables"][1]["tier3"]["parity"][0]["partitions"][0]["mismatches"][0]["ducklake"],
        "3"
    );
    assert_eq!(v["tables"][1]["single_reader_verified"], true);

    let md = rep.to_markdown();
    assert!(md.contains("1 of 2 table(s) passed"), "{md}");
    assert!(
        md.contains("| `lake.good` | pass | pass | pass | pass | not run | source `snap-42` |"),
        "{md}"
    );
    assert!(
        md.contains("| `lake.bad\\|pipe` | **FAIL** | pass | **FAIL** | **FAIL** | not run | single-reader verified |"),
        "{md}"
    );
    assert!(
        md.contains("- Tier 2 failed `next_row_id`: 1 violation(s)\n  - next_row_id 1 < 2"),
        "{md}"
    );
    assert!(md.contains("| p=1 | max | x | 3 | NULL |"), "{md}");
    assert!(
        !md.contains("## `lake.good`"),
        "passing tables get no detail section: {md}"
    );
}

#[test]
fn freshness_for_cutover() {
    let mut t = passing_table("s.t");
    t.source_committed_at = Some(TimestampMicros(100));
    assert!(t.is_fresh_for_cutover(TimestampMicros(100)));
    assert!(!t.is_fresh_for_cutover(TimestampMicros(101)));
    t.passed = false;
    assert!(!t.is_fresh_for_cutover(TimestampMicros(0)));
}

#[test]
fn single_reader_flag() {
    let t = passing_table("s.t");
    let t3 = t.tier3.as_ref().unwrap();
    assert!(single_reader_verified(true, t3));
    assert!(!single_reader_verified(false, t3));
}
