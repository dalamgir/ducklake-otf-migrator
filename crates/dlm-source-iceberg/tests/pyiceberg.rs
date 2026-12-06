//! End-to-end tests against tables written by pyiceberg.
//!
//! The tables are generated at test time by scripts/fixtures/iceberg_pyiceberg.py
//! (metadata holds absolute paths, so they can't be committed). Set
//! `DLM_PYTHON` to a python with pyiceberg[sql-sqlite,pyarrow,pyiceberg-core]
//! (e.g. /tmp/venv-s3/bin/python); without it these tests pass with a note.

use dlm_model::footer::FileStats;
use dlm_model::ids::{ObjectUrl, TableIdent, TimestampMicros};
use dlm_model::reader::{HistoryPolicy, LoadOptions, SourceReader};
use dlm_model::schema::{DataType, FieldId, SchemaId};
use dlm_model::table::{
    BlockerKind, ColumnBinding, NameMapEntry, OpKind, RefKind, SourceFormat, SourceTable, SpecId, TableLocator,
    Transform,
};
use dlm_model::value::Value;
use dlm_source_iceberg::IcebergReader;
use dlm_storage::Storage;
use serde_json::Value as J;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

struct Fixtures {
    _dir: tempfile::TempDir,
    expect: J,
}

fn fixtures() -> Option<&'static Fixtures> {
    static F: OnceLock<Option<Fixtures>> = OnceLock::new();
    F.get_or_init(|| {
        let Ok(py) = std::env::var("DLM_PYTHON") else {
            eprintln!("DLM_PYTHON not set; skipping pyiceberg fixture tests");
            return None;
        };
        let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/fixtures/iceberg_pyiceberg.py");
        let dir = tempfile::tempdir().unwrap();
        let out = std::process::Command::new(&py)
            .arg("-I")
            .arg(&script)
            .arg(dir.path())
            .current_dir(dir.path())
            .output()
            .expect("run fixture script");
        assert!(
            out.status.success(),
            "fixture script failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let expect: J = serde_json::from_slice(&std::fs::read(dir.path().join("expect.json")).unwrap()).unwrap();
        Some(Fixtures { _dir: dir, expect })
    })
    .as_ref()
}

fn reader() -> IcebergReader {
    IcebergReader::new(Arc::new(Storage::local())).with_manifest_concurrency(4)
}

fn locator(e: &J) -> TableLocator {
    TableLocator::new(
        TableIdent::new(["db"], e["name"].as_str().unwrap()),
        SourceFormat::Iceberg,
        ObjectUrl::parse(e["location"].as_str().unwrap()).unwrap(),
    )
}

async fn load(e: &J, history: HistoryPolicy) -> SourceTable {
    let opts = LoadOptions {
        history,
        ..Default::default()
    };
    reader().load(&locator(e), &opts).await.unwrap()
}

fn url(s: &str) -> ObjectUrl {
    ObjectUrl::parse(s).unwrap()
}

/// (id, name) of every field in a pyiceberg schema JSON, nested included.
fn py_fields(schema: &J) -> BTreeSet<(i64, String)> {
    fn walk(t: &J, out: &mut BTreeSet<(i64, String)>) {
        if let Some(fields) = t.get("fields").and_then(|f| f.as_array()) {
            for f in fields {
                out.insert((f["id"].as_i64().unwrap(), f["name"].as_str().unwrap().to_string()));
                walk(&f["type"], out);
            }
        }
        if t.get("type").and_then(|x| x.as_str()) == Some("list") {
            out.insert((t["element-id"].as_i64().unwrap(), "element".into()));
            walk(&t["element"], out);
        }
        if t.get("type").and_then(|x| x.as_str()) == Some("map") {
            out.insert((t["key-id"].as_i64().unwrap(), "key".into()));
            out.insert((t["value-id"].as_i64().unwrap(), "value".into()));
            walk(&t["key"], out);
            walk(&t["value"], out);
        }
    }
    let mut out = BTreeSet::new();
    walk(schema, &mut out);
    out
}

fn value(j: &J) -> Value {
    serde_json::from_value(j.clone()).unwrap()
}

/// Everything the Latest load should agree with pyiceberg on.
async fn check_latest(name: &str) -> Option<SourceTable> {
    let f = fixtures()?;
    let e = &f.expect[name];
    let t = load(e, HistoryPolicy::Latest).await;

    assert_eq!(t.format_version, e["format_version"].as_i64().unwrap().to_string());
    assert_eq!(t.source_uuid.as_deref(), e["table_uuid"].as_str());
    assert_eq!(t.current_schema, SchemaId(e["current_schema_id"].as_i64().unwrap()));
    assert_eq!(t.default_spec, SpecId(e["default_spec_id"].as_i64().unwrap()));
    assert_eq!(
        t.locator.metadata_location.as_ref().map(|u| u.as_str().to_string()),
        Some(url(e["metadata_location"].as_str().unwrap()).as_str().to_string()),
        "{name}: metadata found by listing metadata/"
    );

    // every schema, with native field ids
    let py_schemas = e["schemas"].as_array().unwrap();
    assert_eq!(t.schemas.len(), py_schemas.len());
    for ps in py_schemas {
        let s = &t.schemas[&SchemaId(ps["schema-id"].as_i64().unwrap())];
        let ours: BTreeSet<(i64, String)> = s.all_fields().iter().map(|f| (f.id.0, f.name.clone())).collect();
        assert_eq!(ours, py_fields(ps), "{name}: schema {}", s.id.0);
    }

    // every spec
    let py_specs = e["specs"].as_array().unwrap();
    assert_eq!(t.specs.len(), py_specs.len());
    for ps in py_specs {
        let s = &t.specs[&SpecId(ps["spec-id"].as_i64().unwrap())];
        let py: Vec<(i64, i64, String, String)> = ps["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                (
                    f["source-id"].as_i64().unwrap(),
                    f["field-id"].as_i64().unwrap(),
                    f["name"].as_str().unwrap().to_string(),
                    f["transform"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        let ours: Vec<(i64, i64, String, String)> = s
            .fields
            .iter()
            .map(|f| {
                let tr = match &f.transform {
                    Transform::Identity => "identity".to_string(),
                    Transform::Year => "year".into(),
                    Transform::Month => "month".into(),
                    Transform::Day => "day".into(),
                    Transform::Hour => "hour".into(),
                    Transform::Bucket(n) => format!("bucket[{n}]"),
                    Transform::Truncate(n) => format!("truncate[{n}]"),
                    Transform::Void => "void".into(),
                    Transform::Unknown(u) => u.clone(),
                };
                (f.source_field.0, f.partition_field_id, f.name.clone(), tr)
            })
            .collect();
        assert_eq!(ours, py, "{name}: spec {}", s.id.0);
    }

    // refs
    let py_refs = e["refs"].as_object().unwrap();
    assert_eq!(t.refs.len(), py_refs.len());
    assert_eq!(t.refs[0].kind, RefKind::Main);
    for r in &t.refs {
        let p = &py_refs[&r.name];
        assert_eq!(r.source_id, p["snapshot-id"].as_i64().unwrap().to_string());
        let kind = if r.name == "main" {
            "branch"
        } else {
            p["type"].as_str().unwrap()
        };
        match r.kind {
            RefKind::Main | RefKind::Branch => assert_eq!(kind, "branch"),
            RefKind::Tag => assert_eq!(kind, "tag"),
        }
        assert_eq!(r.max_ref_age_ms, p.get("max-ref-age-ms").and_then(|v| v.as_i64()));
    }

    // properties
    for (k, v) in e["properties"].as_object().unwrap() {
        assert_eq!(
            t.properties.get(k).map(String::as_str),
            v.as_str(),
            "{name}: property {k}"
        );
    }

    // the one synthetic commit
    assert_eq!(t.commits.len(), 1);
    let c = &t.commits[0];
    assert_eq!(c.operation, OpKind::LatestState);
    assert_eq!(c.source_id, e["current_snapshot_id"].as_i64().unwrap().to_string());
    assert!(c.parent.is_none());
    let snaps = e["snapshots"].as_array().unwrap();
    let head = snaps.last().unwrap();
    assert_eq!(
        c.committed_at,
        TimestampMicros::from_millis(head["timestamp_ms"].as_i64().unwrap())
    );
    assert_eq!(c.sequence_number, head["sequence_number"].as_i64().unwrap());
    assert_eq!(
        c.schema,
        SchemaId(
            head["schema_id"]
                .as_i64()
                .unwrap_or(e["current_schema_id"].as_i64().unwrap())
        )
    );
    assert!(c.deletes.is_empty(), "pyiceberg writes no delete files");

    let py_files = e["files"].as_array().unwrap();
    assert_eq!(c.files_added.len(), py_files.len(), "{name}: live file count");
    let by_key: BTreeMap<&ObjectUrl, _> = c.files_added.iter().map(|f| (&f.key, f)).collect();
    for pf in py_files {
        let key = url(pf["path"].as_str().unwrap());
        let f = by_key.get(&key).unwrap_or_else(|| panic!("{name}: missing {key}"));
        assert_eq!(f.record_count, pf["record_count"].as_u64().unwrap());
        assert_eq!(f.size, pf["size"].as_u64().unwrap());
        assert_eq!(f.spec, SpecId(pf["spec_id"].as_i64().unwrap()));
        assert_eq!(f.binding, ColumnBinding::FieldIds);
        let part: Vec<Value> = pf["partition"].as_array().unwrap().iter().map(value).collect();
        assert_eq!(f.partition, part, "{name}: partition of {key}");
        let empty = FileStats::default();
        let stats = f.stats.as_ref().unwrap_or(&empty);
        for (fid, ps) in pf["stats"].as_object().unwrap() {
            let s = stats
                .columns
                .get(&FieldId(fid.parse().unwrap()))
                .unwrap_or_else(|| panic!("{name}: no stats for field {fid}"));
            assert_eq!(s.value_count, ps["value_count"].as_u64(), "{name} {fid}");
            assert_eq!(s.null_count, ps["null_count"].as_u64(), "{name} {fid}");
            assert_eq!(s.nan_count, ps["nan_count"].as_u64(), "{name} {fid}");
            assert_eq!(s.column_size_bytes, ps["column_size"].as_u64(), "{name} {fid}");
            if !ps["min"].is_null() {
                assert_eq!(s.min.as_ref(), Some(&value(&ps["min"])), "{name} {fid} min");
                assert_eq!(s.max.as_ref(), Some(&value(&ps["max"])), "{name} {fid} max");
            }
        }
    }
    Some(t)
}

#[tokio::test]
async fn unpartitioned_v2_latest() {
    let Some(t) = check_latest("unpartitioned_v2").await else {
        return;
    };
    let e = &fixtures().unwrap().expect["unpartitioned_v2"];
    // decimal, date, timestamp types survive
    let s = t.schema();
    assert_eq!(
        s.field(FieldId(6)).unwrap().ty,
        DataType::Decimal {
            precision: 10,
            scale: 2
        }
    );
    assert!(matches!(s.field(FieldId(9)).unwrap().ty, DataType::TimestampTz { .. }));
    assert!(!s.field(FieldId(1)).unwrap().nullable);
    // the rolled-back append is reported, the tag/branch on main are not dropped
    let lineage: BTreeSet<String> = e["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["snapshot_id"].as_i64().unwrap().to_string())
        .collect();
    let all: BTreeSet<String> = e["all_snapshot_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_i64().unwrap().to_string())
        .collect();
    let dropped: BTreeSet<String> = t.dropped_history.iter().map(|d| d.source_id.clone()).collect();
    assert_eq!(dropped, all.difference(&lineage).cloned().collect());
    assert_eq!(dropped.len(), 1);
    assert!(t.dropped_history[0].reason.contains("unreachable"));
    assert!(
        t.refs
            .iter()
            .any(|r| r.name == "before_delete" && r.kind == RefKind::Tag)
    );
    assert!(t.refs.iter().any(|r| r.name == "side" && r.kind == RefKind::Branch));
    assert!(t.blockers.is_empty(), "{:?}", t.blockers);
}

#[tokio::test]
async fn identity_and_day_partitions() {
    let Some(t) = check_latest("partitioned").await else {
        return;
    };
    let f = &t.commits[0].files_added[0];
    assert!(matches!(f.partition[0], Value::String(_)));
    assert!(matches!(f.partition[1], Value::Date(_)), "day transform yields a date");
}

#[tokio::test]
async fn partition_evolution() {
    let Some(t) = check_latest("partition_evolution").await else {
        return;
    };
    assert_eq!(t.specs.len(), 2);
    let specs: BTreeSet<SpecId> = t.commits[0].files_added.iter().map(|f| f.spec).collect();
    assert_eq!(specs, [SpecId(0), SpecId(1)].into(), "files under both specs");
    let s1 = &t.specs[&SpecId(1)];
    assert!(s1.fields.iter().any(|f| f.transform == Transform::Bucket(4)));
    assert!(s1.fields.iter().any(|f| f.transform == Transform::Truncate(2)));
    assert!(t.blockers.iter().any(|b| b.kind == BlockerKind::TruncateTransform));
    for f in &t.commits[0].files_added {
        assert_eq!(f.partition.len(), t.specs[&f.spec].fields.len());
    }
}

#[tokio::test]
async fn schema_evolution() {
    let Some(t) = check_latest("schema_evolution").await else {
        return;
    };
    assert_eq!(t.schemas.len(), 2);
    let old = &t.schemas[&SchemaId(0)];
    let new = t.schema();
    assert_eq!(old.field(FieldId(1)).unwrap().ty, DataType::Int32);
    assert_eq!(new.field(FieldId(1)).unwrap().ty, DataType::Int64);
    assert_eq!(old.field(FieldId(2)).unwrap().name, "old_name");
    assert_eq!(new.field(FieldId(2)).unwrap().name, "new_name");
    assert!(old.field(FieldId(3)).is_some() && new.field(FieldId(3)).is_none());
    assert_eq!(t.max_field_id(), Some(FieldId(4)));
}

#[tokio::test]
async fn nested_types() {
    let Some(t) = check_latest("nested").await else { return };
    // pyiceberg reassigns ids breadth-first on create: loc=2 (lat 5, lon 6),
    // tags=3 (element 7), attrs=4 (key 8, value 9)
    let s = t.schema();
    let DataType::List { element } = &s.top_level("tags").unwrap().ty else {
        panic!()
    };
    assert_eq!(element.id, FieldId(7));
    let DataType::Map { key, value } = &s.top_level("attrs").unwrap().ty else {
        panic!()
    };
    assert_eq!((key.id, value.id), (FieldId(8), FieldId(9)));
    let DataType::Struct { fields } = &s.top_level("loc").unwrap().ty else {
        panic!()
    };
    assert_eq!(fields.iter().map(|f| f.id.0).collect::<Vec<_>>(), vec![5, 6]);
    assert_eq!(fields.len(), 2);
}

#[tokio::test]
async fn name_mapping_fallback() {
    let Some(t) = check_latest("name_mapped").await else {
        return;
    };
    let e = &fixtures().unwrap().expect["name_mapped"];
    fn py(m: &J) -> Vec<NameMapEntry> {
        let mut out = vec![];
        for f in m.as_array().unwrap() {
            let Some(id) = f.get("field-id").and_then(|v| v.as_i64()) else {
                continue;
            };
            let children = f.get("fields").map(py).unwrap_or_default();
            for n in f["names"].as_array().unwrap() {
                out.push(NameMapEntry {
                    source_name: n.as_str().unwrap().into(),
                    field_id: FieldId(id),
                    is_partition: false,
                    children: children.clone(),
                });
            }
        }
        out
    }
    let m = t
        .fallback_name_map
        .as_ref()
        .expect("name map from schema.name-mapping.default");
    assert_eq!(m.entries, py(&e["name_mapping"]));
    assert_eq!(m.entries[2].children.len(), 2, "nested struct mapping");
    // files lack field ids; the reader still says FieldIds and the planner
    // switches to the fallback map after reading footers
    let ext = url(&format!("{}/external", e["location"].as_str().unwrap()));
    for f in &t.commits[0].files_added {
        assert!(f.key.as_str().contains("/external/plain-"), "{} vs {ext}", f.key);
    }
}

#[tokio::test]
async fn v1_table() {
    let Some(t) = check_latest("v1_table").await else {
        return;
    };
    assert_eq!(t.format_version, "1");
    for f in &t.commits[0].files_added {
        assert_eq!(f.sequence_number, Some(0), "v1 data sequence numbers are 0");
    }
}

/// Replay Full history and compare the live set after each commit with what
/// a pyiceberg scan of that snapshot sees.
#[tokio::test]
async fn full_history_replays_to_pyiceberg_scans() {
    let Some(f) = fixtures() else { return };
    for (name, e) in f.expect.as_object().unwrap() {
        let t = load(e, HistoryPolicy::Full).await;
        let snaps = e["snapshots"].as_array().unwrap();
        assert_eq!(t.commits.len(), snaps.len(), "{name}");
        let mut live: BTreeSet<ObjectUrl> = BTreeSet::new();
        for (i, (c, s)) in t.commits.iter().zip(snaps).enumerate() {
            assert_eq!(c.source_id, s["snapshot_id"].as_i64().unwrap().to_string(), "{name}");
            assert_eq!(c.sequence_number, s["sequence_number"].as_i64().unwrap());
            assert_eq!(
                c.committed_at,
                TimestampMicros::from_millis(s["timestamp_ms"].as_i64().unwrap())
            );
            if i == 0 {
                assert_eq!(c.summary.get("dlm.base_state").map(String::as_str), Some("true"));
                assert!(c.parent.is_none());
            } else {
                assert_eq!(c.parent.as_deref(), Some(t.commits[i - 1].source_id.as_str()));
                assert_ne!(c.operation, OpKind::LatestState);
            }
            for r in &c.files_removed {
                assert!(live.remove(r), "{name}: removes {r} which isn't live");
            }
            for a in &c.files_added {
                assert!(live.insert(a.key.clone()), "{name}: adds {} twice", a.key);
            }
            let want: BTreeSet<ObjectUrl> = s["live"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| url(p.as_str().unwrap()))
                .collect();
            assert_eq!(live, want, "{name}: live set after snapshot {}", c.source_id);
        }
        // last:1 is the current state as a base commit
        let t1 = load(e, HistoryPolicy::Last(1)).await;
        assert_eq!(t1.commits.len(), 1);
        assert_eq!(t1.commits[0].files_added.len(), e["files"].as_array().unwrap().len());
        // since: the first snapshot's time keeps them all
        let first_ts = snaps[0]["timestamp_ms"].as_i64().unwrap();
        let ts = load(e, HistoryPolicy::Since(TimestampMicros::from_millis(first_ts))).await;
        assert_eq!(ts.commits.len(), snaps.len());
        // a time after the last commit still yields the current state
        let late = load(e, HistoryPolicy::Since(TimestampMicros::from_millis(i64::MAX / 2000))).await;
        assert_eq!(late.commits.len(), 1);
    }
}

#[tokio::test]
async fn explicit_metadata_location_and_file_checks() {
    let Some(f) = fixtures() else { return };
    let e = &f.expect["partitioned"];
    let mut loc = locator(e);
    loc.metadata_location = Some(url(e["metadata_location"].as_str().unwrap()));
    let opts = LoadOptions {
        check_files: true,
        ..Default::default()
    };
    let t = reader().load(&loc, &opts).await.unwrap();
    assert!(!t.commits[0].files_added.is_empty());
    for f in &t.commits[0].files_added {
        assert!(f.etag.is_some(), "check_files fills etags");
    }
}
