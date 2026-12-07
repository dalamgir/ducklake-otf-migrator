//! The delta-kernel-rs side: engine construction and row visitors over scan
//! metadata and raw commit actions.

use delta_kernel::engine_data::{FilteredRowVisitor, GetData, RowIndexIterator, RowVisitor, TypedGetData};
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{DataType, MapType};
use delta_kernel::{Engine, KernelResult};
use delta_kernel_default_engine::DefaultEngineBuilder;
use delta_kernel_default_engine::storage::store_from_url_opts;
use dlm_model::{DlmError, Result};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock};
use url::Url;

pub fn kerr(e: impl std::fmt::Display) -> DlmError {
    DlmError::InvalidSource(format!("delta-kernel: {e}"))
}

/// Build the default (object_store) engine for a table root. Storage options
/// are the reader's configured options, then the locator's catalog
/// properties, then `AWS_*`/`GOOGLE_*`/`AZURE_*` environment variables
/// (lowercased, as dlm-storage does). object_store ignores keys it doesn't
/// know, so passing Glue/HMS parameters through is harmless.
pub fn build_engine(root: &Url, options: &BTreeMap<String, String>) -> Result<Arc<dyn Engine>> {
    let mut opts: HashMap<String, String> = std::env::vars()
        .filter(|(k, _)| k.starts_with("AWS_") || k.starts_with("GOOGLE_") || k.starts_with("AZURE_"))
        .map(|(k, v)| (k.to_ascii_lowercase(), v))
        .collect();
    opts.extend(options.iter().map(|(k, v)| (k.clone(), v.clone())));
    let store = store_from_url_opts(root, opts).map_err(|e| DlmError::Storage(format!("{root}: {e}")))?;
    Ok(Arc::new(DefaultEngineBuilder::new(store).build()))
}

/// `add.deletionVector` (or `remove.deletionVector`) as read from a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawDv {
    pub storage_type: String,
    pub path_or_inline_dv: String,
    pub offset: Option<i32>,
    pub size_in_bytes: i32,
    pub cardinality: i64,
}

/// One live file from scan metadata (the fields of kernel's `ScanFile`, plus
/// the raw stats JSON that `ScanFile` drops after reading `numRecords`).
#[derive(Debug, Clone)]
pub struct RawFile {
    pub path: String,
    pub size: i64,
    pub stats: Option<String>,
    pub dv: Option<RawDv>,
    pub partition_values: HashMap<String, String>,
}

fn string_map() -> DataType {
    DataType::from(MapType::new(DataType::STRING, DataType::STRING, true))
}

fn col(parts: &[&str]) -> ColumnName {
    ColumnName::new(parts.iter().copied())
}

fn dv_leaves(prefix: &[&str]) -> (Vec<ColumnName>, Vec<DataType>) {
    let mut names = vec![];
    for leaf in ["storageType", "pathOrInlineDv", "offset", "sizeInBytes", "cardinality"] {
        let mut p = prefix.to_vec();
        p.push("deletionVector");
        p.push(leaf);
        names.push(col(&p));
    }
    (
        names,
        vec![
            DataType::STRING,
            DataType::STRING,
            DataType::INTEGER,
            DataType::INTEGER,
            DataType::LONG,
        ],
    )
}

fn read_dv<'a>(getters: &[&'a dyn GetData<'a>], row: usize, what: &str) -> KernelResult<Option<RawDv>> {
    let st: Option<String> = getters[0].get_opt(row, &format!("{what}.deletionVector.storageType"))?;
    let Some(storage_type) = st else { return Ok(None) };
    let path: String = getters[1].get(row, &format!("{what}.deletionVector.pathOrInlineDv"))?;
    let offset: Option<i32> = getters[2].get_opt(row, &format!("{what}.deletionVector.offset"))?;
    let size: i32 = getters[3].get(row, &format!("{what}.deletionVector.sizeInBytes"))?;
    let card: i64 = getters[4].get(row, &format!("{what}.deletionVector.cardinality"))?;
    Ok(Some(RawDv {
        storage_type,
        path_or_inline_dv: path,
        offset,
        size_in_bytes: size,
        cardinality: card,
    }))
}

// Scan rows: kernel's SCAN_ROW_SCHEMA (scan/log_replay.rs), the subset ScanFileVisitor
// (scan/state.rs) reads, plus the stats string.
static SCAN_LEAVES: LazyLock<(Vec<ColumnName>, Vec<DataType>)> = LazyLock::new(|| {
    let mut names = vec![col(&["path"]), col(&["size"]), col(&["stats"])];
    let mut types = vec![DataType::STRING, DataType::LONG, DataType::STRING];
    let (n, t) = dv_leaves(&[]);
    names.extend(n);
    types.extend(t);
    names.push(col(&["fileConstantValues", "partitionValues"]));
    types.push(string_map());
    (names, types)
});

#[derive(Default)]
pub struct ScanFileCollector {
    pub files: Vec<RawFile>,
}

impl FilteredRowVisitor for ScanFileCollector {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        (&SCAN_LEAVES.0, &SCAN_LEAVES.1)
    }

    fn visit_filtered<'a>(&mut self, getters: &[&'a dyn GetData<'a>], rows: RowIndexIterator<'_>) -> KernelResult<()> {
        for row in rows {
            let Some(path) = getters[0].get_opt(row, "scanFile.path")? else {
                continue;
            };
            let size: i64 = getters[1].get(row, "scanFile.size")?;
            let stats: Option<String> = getters[2].get_opt(row, "scanFile.stats")?;
            let dv = read_dv(&getters[3..8], row, "scanFile")?;
            let partition_values: HashMap<String, String> =
                getters[8].get(row, "scanFile.fileConstantValues.partitionValues")?;
            self.files.push(RawFile {
                path,
                size,
                stats,
                dv,
                partition_values,
            });
        }
        Ok(())
    }
}

/// A raw `add` action from a commit.
#[derive(Debug, Clone)]
pub struct RawAdd {
    pub file: RawFile,
    pub data_change: bool,
}

/// A raw `remove` action from a commit.
#[derive(Debug, Clone)]
pub struct RawRemove {
    pub path: String,
    pub data_change: bool,
    pub dv: Option<RawDv>,
}

static ACTION_LEAVES: LazyLock<(Vec<ColumnName>, Vec<DataType>)> = LazyLock::new(|| {
    let mut names = vec![
        col(&["add", "path"]),
        col(&["add", "size"]),
        col(&["add", "stats"]),
        col(&["add", "dataChange"]),
        col(&["add", "partitionValues"]),
    ];
    let mut types = vec![
        DataType::STRING,
        DataType::LONG,
        DataType::STRING,
        DataType::BOOLEAN,
        string_map(),
    ];
    let (n, t) = dv_leaves(&["add"]);
    names.extend(n);
    types.extend(t);
    names.extend([col(&["remove", "path"]), col(&["remove", "dataChange"])]);
    types.extend([DataType::STRING, DataType::BOOLEAN]);
    let (n, t) = dv_leaves(&["remove"]);
    names.extend(n);
    types.extend(t);
    names.extend([
        col(&["commitInfo", "operation"]),
        col(&["commitInfo", "inCommitTimestamp"]),
    ]);
    types.extend([DataType::STRING, DataType::LONG]);
    (names, types)
});

/// Collects add/remove/commitInfo rows of one commit, in log order.
#[derive(Default)]
pub struct ActionCollector {
    pub adds: Vec<RawAdd>,
    pub removes: Vec<RawRemove>,
    pub operation: Option<String>,
    pub in_commit_timestamp: Option<i64>,
}

impl RowVisitor for ActionCollector {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        (&ACTION_LEAVES.0, &ACTION_LEAVES.1)
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            if let Some(path) = getters[0].get_opt(row, "add.path")? {
                let size: i64 = getters[1].get(row, "add.size")?;
                let stats: Option<String> = getters[2].get_opt(row, "add.stats")?;
                let data_change: Option<bool> = getters[3].get_opt(row, "add.dataChange")?;
                let pv: Option<HashMap<String, String>> = getters[4].get_opt(row, "add.partitionValues")?;
                let dv = read_dv(&getters[5..10], row, "add")?;
                self.adds.push(RawAdd {
                    file: RawFile {
                        path,
                        size,
                        stats,
                        dv,
                        partition_values: pv.unwrap_or_default(),
                    },
                    data_change: data_change.unwrap_or(true),
                });
            } else if let Some(path) = getters[10].get_opt(row, "remove.path")? {
                let data_change: Option<bool> = getters[11].get_opt(row, "remove.dataChange")?;
                let dv = read_dv(&getters[12..17], row, "remove")?;
                self.removes.push(RawRemove {
                    path,
                    data_change: data_change.unwrap_or(true),
                    dv,
                });
            } else {
                let op: Option<String> = getters[17].get_opt(row, "commitInfo.operation")?;
                let ict: Option<i64> = getters[18].get_opt(row, "commitInfo.inCommitTimestamp")?;
                if op.is_some() {
                    self.operation = op;
                }
                if ict.is_some() {
                    self.in_commit_timestamp = ict;
                }
            }
        }
        Ok(())
    }
}

/// Decode Z85 (ZeroMQ base-85), as the Delta protocol uses for DV uuids and
/// inline bitmaps.
pub fn z85_decode(s: &str) -> Option<Vec<u8>> {
    const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    if !s.len().is_multiple_of(5) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 5 * 4);
    for chunk in s.as_bytes().chunks(5) {
        let mut v: u64 = 0;
        for &c in chunk {
            let d = ALPHABET.iter().position(|&a| a == c)? as u64;
            v = v * 85 + d;
        }
        if v > u32::MAX as u64 {
            return None;
        }
        out.extend_from_slice(&(v as u32).to_be_bytes());
    }
    Some(out)
}

/// The file a persisted DV lives in, relative to the table root (`u`) or
/// absolute (`p`); `None` for inline DVs. Protocol "Deletion Vector
/// Descriptor Schema": `u` = `<random prefix><20-char z85 uuid>`, file
/// `<prefix>/deletion_vector_<uuid>.bin`.
pub fn dv_file(dv: &RawDv) -> Option<String> {
    match dv.storage_type.as_str() {
        "u" => {
            let p = &dv.path_or_inline_dv;
            if p.len() < 20 {
                return None;
            }
            let (prefix, enc) = p.split_at(p.len() - 20);
            let bytes = z85_decode(enc)?;
            let u = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
            let uuid = format!(
                "{}-{}-{}-{}-{}",
                &u[0..8],
                &u[8..12],
                &u[12..16],
                &u[16..20],
                &u[20..32]
            );
            Some(if prefix.is_empty() {
                format!("deletion_vector_{uuid}.bin")
            } else {
                format!("{prefix}/deletion_vector_{uuid}.bin")
            })
        }
        "p" => Some(dv.path_or_inline_dv.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn z85_round_trip_known_vector() {
        // ZeroMQ RFC 32 test vector.
        assert_eq!(
            z85_decode("HelloWorld").unwrap(),
            vec![0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B]
        );
    }

    #[test]
    fn dv_file_from_protocol_example() {
        // PROTOCOL.md "Deletion Vector Descriptor Schema" example.
        let dv = RawDv {
            storage_type: "u".into(),
            path_or_inline_dv: "ab^-aqEH.-t@S}K{vb[*k^".into(),
            offset: Some(4),
            size_in_bytes: 40,
            cardinality: 6,
        };
        assert_eq!(
            dv_file(&dv).unwrap(),
            "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"
        );
    }
}
