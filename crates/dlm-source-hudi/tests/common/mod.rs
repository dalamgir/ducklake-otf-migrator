//! Shared test helpers: unpack fixture tables, load them.
#![allow(dead_code)]

use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::reader::{LoadOptions, SourceReader};
use dlm_model::table::{SourceFormat, SourceTable, TableLocator};
use dlm_source_hudi::HudiReader;
use dlm_storage::Storage;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub fn fixture_zip(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/hudi-rs")
        .join(format!("{name}.zip"))
}

/// Unpack `tests/fixtures/hudi-rs/<name>.zip` into a temp dir; returns the
/// dir guard and the table root (`<tmp>/<name>`).
pub fn unpack(name: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let f = std::fs::File::open(fixture_zip(name)).unwrap();
    let mut z = zip::ZipArchive::new(f).unwrap();
    z.extract(dir.path()).unwrap();
    let root = dir.path().join(name);
    assert!(
        root.join(".hoodie/hoodie.properties").exists(),
        "{name}: no hoodie.properties"
    );
    (dir, root)
}

pub fn locator(dir: &Path) -> TableLocator {
    let url = ObjectUrl::parse(&dir.display().to_string()).unwrap();
    let name = dir.file_name().unwrap().to_string_lossy().to_string();
    TableLocator::new(TableIdent::new(Vec::<String>::new(), name), SourceFormat::Hudi, url)
}

pub async fn load_dir(dir: &Path, opts: &LoadOptions) -> dlm_model::Result<SourceTable> {
    let reader = HudiReader::new(Arc::new(Storage::local()));
    reader.load(&locator(dir), opts).await
}

pub fn live_rows(t: &SourceTable) -> u64 {
    t.commits
        .iter()
        .flat_map(|c| &c.files_added)
        .map(|f| f.record_count)
        .sum()
}
