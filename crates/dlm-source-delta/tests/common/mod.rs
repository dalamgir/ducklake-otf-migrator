#![allow(dead_code)]
use delta_kernel::Snapshot;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel_default_engine::DefaultEngineBuilder;
use delta_kernel_default_engine::storage::store_from_url;
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::reader::{LoadOptions, SourceReader};
use dlm_model::table::{DeleteChange, SourceFormat, SourceTable, TableLocator};
use dlm_source_delta::DeltaReader;
use dlm_storage::Storage;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub fn fixture(rel: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(rel)
}

pub fn locator(dir: &Path) -> TableLocator {
    let name = dir.file_name().unwrap().to_string_lossy().to_string();
    TableLocator::new(
        TableIdent::new(Vec::<String>::new(), name),
        SourceFormat::Delta,
        ObjectUrl::parse(dir.to_str().unwrap()).unwrap(),
    )
}

pub async fn load_dir(dir: &Path, opts: &LoadOptions) -> dlm_model::Result<SourceTable> {
    let reader = DeltaReader::new(Arc::new(Storage::local()));
    reader.load(&locator(dir), opts).await
}

pub async fn load(rel: &str) -> SourceTable {
    load_dir(&fixture(rel), &LoadOptions::default()).await.unwrap()
}

/// Live row count as kernel's own scan computes it (DVs applied).
pub fn kernel_row_count(dir: &Path) -> u64 {
    let url = url::Url::from_directory_path(dir).unwrap();
    let store = store_from_url(&url).unwrap();
    let engine: Arc<dyn delta_kernel::Engine> = Arc::new(DefaultEngineBuilder::new(store).build());
    let snap = Snapshot::builder_for(url.as_str()).build(engine.as_ref()).unwrap();
    let scan = snap.scan_builder().build().unwrap();
    let mut n = 0u64;
    for data in scan.execute(engine.clone()).unwrap() {
        let data = data.unwrap();
        let batch = ArrowEngineData::try_from_engine_data(data).unwrap();
        n += batch.record_batch().num_rows() as u64;
    }
    n
}

/// sum(record_count) - sum(DV cardinality) over the table's commits (latest state).
pub fn live_rows(t: &SourceTable) -> u64 {
    let mut n: u64 = 0;
    let mut d: u64 = 0;
    for c in &t.commits {
        n += c.files_added.iter().map(|f| f.record_count).sum::<u64>();
        for del in &c.deletes {
            if let DeleteChange::Positions { cardinality, .. } = del {
                d += cardinality;
            }
        }
    }
    n - d
}
