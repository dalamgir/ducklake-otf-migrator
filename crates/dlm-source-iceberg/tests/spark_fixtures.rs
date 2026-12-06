//! Tables written by Spark (stream S5's fixtures: v2 merge-on-read position
//! deletes, v3 deletion vectors). Set `DLM_ICEBERG_FIXTURES` to the directory
//! holding them; every table found under it (a directory with a `metadata/`
//! dir holding `*.metadata.json`) is loaded and checked against invariants.
//! Without the variable the test passes with a note.

use dlm_model::DlmError;
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::reader::{HistoryPolicy, LoadOptions, SourceReader};
use dlm_model::table::{DeleteChange, PositionSource, SourceFormat, TableLocator};
use dlm_source_iceberg::IcebergReader;
use dlm_storage::Storage;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn find_tables(dir: &Path, depth: usize, out: &mut Vec<PathBuf>) {
    let md = dir.join("metadata");
    if md.is_dir()
        && std::fs::read_dir(&md)
            .map(|r| {
                r.flatten()
                    .any(|e| e.file_name().to_string_lossy().contains(".metadata.json"))
            })
            .unwrap_or(false)
    {
        out.push(dir.to_path_buf());
        return;
    }
    if depth == 0 {
        return;
    }
    if let Ok(rd) = std::fs::read_dir(dir) {
        let mut subs: Vec<PathBuf> = rd.flatten().map(|e| e.path()).filter(|p| p.is_dir()).collect();
        subs.sort();
        for s in subs {
            find_tables(&s, depth - 1, out);
        }
    }
}

#[tokio::test]
async fn spark_fixture_tables_satisfy_invariants() {
    let Ok(root) = std::env::var("DLM_ICEBERG_FIXTURES") else {
        eprintln!("DLM_ICEBERG_FIXTURES not set; skipping Spark fixture tests");
        return;
    };
    let mut tables = Vec::new();
    find_tables(Path::new(&root), 4, &mut tables);
    assert!(!tables.is_empty(), "no Iceberg tables under {root}");
    let storage = Arc::new(Storage::local());
    let reader = IcebergReader::new(storage.clone());
    let mut total_deletes = 0;
    for dir in tables {
        let name = dir.file_name().unwrap().to_string_lossy().to_string();
        let loc = TableLocator::new(
            TableIdent::new(Vec::<String>::new(), name.clone()),
            SourceFormat::Iceberg,
            ObjectUrl::parse(dir.to_str().unwrap()).unwrap(),
        );
        let t = match reader.load(&loc, &LoadOptions::default()).await {
            Ok(t) => t,
            Err(DlmError::Unsupported(m)) => {
                eprintln!("{name}: refused (unsupported): {m}");
                continue;
            }
            Err(e) => panic!("{name}: {e}"),
        };
        let c = &t.commits[0];
        let live: BTreeSet<&ObjectUrl> = c.files_added.iter().map(|f| &f.key).collect();
        let mut dvs = 0;
        let mut pos_files = 0;
        for d in &c.deletes {
            match d {
                DeleteChange::Positions {
                    target,
                    source: PositionSource::IcebergDv { puffin, offset, length },
                    cardinality,
                } => {
                    dvs += 1;
                    assert!(live.contains(target), "{name}: DV target {target} not live");
                    assert!(*offset >= 4 && *length > 0 && *cardinality > 0, "{name}: {d:?}");
                    // Puffin deletion-vector-v1 blob: u32 BE length, magic D1 D3 39 64
                    let head = storage.get_range(puffin, *offset..*offset + 8).await.unwrap();
                    assert_eq!(&head[4..8], &[0xD1, 0xD3, 0x39, 0x64], "{name}: DV magic in {puffin}");
                    let len = u32::from_be_bytes(head[0..4].try_into().unwrap()) as u64;
                    assert_eq!(
                        len + 8,
                        *length,
                        "{name}: DV blob length prefix (magic + bitmap) + len + crc"
                    );
                }
                DeleteChange::PositionFile {
                    record_count,
                    referenced_data_file,
                    ..
                } => {
                    pos_files += 1;
                    assert!(*record_count > 0);
                    if let Some(r) = referenced_data_file {
                        assert!(live.contains(r), "{name}: position file target {r} not live");
                    }
                }
                DeleteChange::Equality { .. } => {}
                other => panic!("{name}: unexpected delete {other:?}"),
            }
        }
        total_deletes += dvs + pos_files;
        eprintln!(
            "{name}: v{} {} live files, {dvs} DVs, {pos_files} position files, blockers {:?}",
            t.format_version,
            c.files_added.len(),
            t.blockers.iter().map(|b| &b.kind).collect::<Vec<_>>()
        );

        // Full history replays to the same live set.
        let full = reader
            .load(
                &loc,
                &LoadOptions {
                    history: HistoryPolicy::Full,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut replay: BTreeSet<ObjectUrl> = BTreeSet::new();
        for c in &full.commits {
            for r in &c.files_removed {
                replay.remove(r);
            }
            replay.extend(c.files_added.iter().map(|f| f.key.clone()));
        }
        let want: BTreeSet<ObjectUrl> = live.into_iter().cloned().collect();
        assert_eq!(replay, want, "{name}: full replay vs latest");
    }
    eprintln!("{total_deletes} delete changes checked");
}
