//! Prefix scan for catalog-less lakes: list a prefix once and classify each
//! directory by its markers. `<root>/<table>/` is a table with an empty
//! namespace; a directory that is not a table is a database, and its
//! children are tried as tables (`<root>/<db>/<table>/`, one level only).
//!
//! A directory is a table when it holds `_delta_log/` (Delta), `.hoodie/`
//! (Hudi), `metadata/*.metadata.json` (Iceberg), or data files directly or
//! under `k=v` directories (Hive; Parquet is read, other formats go to
//! rewrite). Catalog-less Hive tables carry no schema or partitions: the
//! Hive reader infers both and flags them as low confidence.

use crate::classify::classify_markers;
use crate::{Catalog, DiscoveredTable, Route, props};
use async_trait::async_trait;
use dlm_model::Result;
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::table::{SourceFormat, TableLocator};
use dlm_storage::Storage;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Lists a prefix. Read-only.
#[derive(Debug, Clone)]
pub struct PrefixScan {
    storage: Arc<Storage>,
    root: ObjectUrl,
    cache: Arc<tokio::sync::OnceCell<Vec<DiscoveredTable>>>,
}

/// Directory tree of relative object paths.
#[derive(Debug, Default)]
struct Dir {
    files: Vec<(String, u64)>,
    dirs: BTreeMap<String, Dir>,
}

impl Dir {
    fn insert(&mut self, rel: &str, size: u64) {
        match rel.split_once('/') {
            Some((d, rest)) => self.dirs.entry(d.to_string()).or_default().insert(rest, size),
            None => self.files.push((rel.to_string(), size)),
        }
    }

    /// Every file path below this directory, relative to it.
    fn all_paths(&self, prefix: &str, out: &mut Vec<String>) {
        for (f, _) in &self.files {
            out.push(format!("{prefix}{f}"));
        }
        for (d, sub) in &self.dirs {
            sub.all_paths(&format!("{prefix}{d}/"), out);
        }
    }
}

fn hidden(name: &str) -> bool {
    name.starts_with('_') || name.starts_with('.')
}

fn is_kv(name: &str) -> bool {
    matches!(name.split_once('='), Some((k, _)) if !k.is_empty() && !name[k.len() + 1..].contains('='))
}

/// The data file extension of a name, if it looks like one.
fn data_ext(name: &str) -> Option<&'static str> {
    let n = name.to_ascii_lowercase();
    if hidden(&n) {
        return None;
    }
    if n.ends_with(".parquet") || n.ends_with(".parq") || n.ends_with(".snappy.parquet") {
        Some("parquet")
    } else if n.ends_with(".orc") {
        Some("orc")
    } else if n.ends_with(".avro") {
        Some("avro")
    } else if n.ends_with(".csv") || n.ends_with(".json") || n.ends_with(".txt") || n.ends_with(".csv.gz") {
        Some("text")
    } else if n.starts_with("part-") || n.starts_with("0000") {
        // Hive/Spark output without an extension: assume Parquet; the
        // reader checks the footer.
        Some("parquet")
    } else {
        None
    }
}

/// Data file formats under `dir`, through `k=v` directories only.
fn hive_formats(dir: &Dir, out: &mut BTreeMap<&'static str, usize>) {
    for (f, size) in &dir.files {
        if *size > 0 {
            if let Some(e) = data_ext(f) {
                *out.entry(e).or_default() += 1;
            }
        }
    }
    for (d, sub) in &dir.dirs {
        if is_kv(d) {
            hive_formats(sub, out);
        }
    }
}

impl PrefixScan {
    pub fn new(storage: Arc<Storage>, root: ObjectUrl) -> Self {
        PrefixScan {
            storage,
            root: root.as_dir(),
            cache: Default::default(),
        }
    }

    async fn tree(&self) -> Result<Dir> {
        let mut root = Dir::default();
        for o in self.storage.list(&self.root).await? {
            if let Some(rel) = o.url.relative_to(&self.root) {
                root.insert(rel, o.size);
            }
        }
        Ok(root)
    }

    /// Classify one directory as a table, or `None`.
    fn classify_dir(&self, ns: &[String], name: &str, dir: &Dir) -> Result<Option<DiscoveredTable>> {
        let mut rel = vec![];
        dir.all_paths("", &mut rel);
        let location = self
            .root
            .join(&ns.iter().map(|n| format!("{n}/")).collect::<String>())?
            .join(name)?;
        let ident = TableIdent::new(ns.to_vec(), name);
        if let Some(hit) = classify_markers(&location, rel.iter().map(String::as_str)) {
            let mut locator = TableLocator::new(ident, hit.format, location);
            locator.metadata_location = hit.metadata_location;
            locator
                .properties
                .insert(props::DISCOVERED_BY.into(), "prefix-scan".into());
            return Ok(Some(DiscoveredTable {
                locator,
                route: Route::Read,
                notes: vec![],
            }));
        }
        let mut formats = BTreeMap::new();
        hive_formats(dir, &mut formats);
        // A stray JSON/CSV/text file next to the partition directories
        // (manifests, notes) doesn't make a Parquet table a text table.
        let root_text = dir
            .files
            .iter()
            .filter(|(f, size)| *size > 0 && data_ext(f) == Some("text"))
            .count();
        if formats.get("text") == Some(&root_text) && formats.len() > 1 {
            formats.remove("text");
        }
        if formats.is_empty() {
            return Ok(None);
        }
        let mut locator = TableLocator::new(ident, SourceFormat::Hive, location);
        locator
            .properties
            .insert(props::DISCOVERED_BY.into(), "prefix-scan".into());
        let notes = vec!["catalog-less Hive table: schema and partitions are inferred (low confidence)".to_string()];
        let route = if formats.len() == 1 && formats.contains_key("parquet") {
            Route::Read
        } else {
            let list: Vec<String> = formats.iter().map(|(k, n)| format!("{n} {k}")).collect();
            locator.properties.insert(
                props::INPUT_FORMAT.into(),
                formats.keys().copied().collect::<Vec<_>>().join(","),
            );
            Route::Rewrite(format!("non-Parquet data files ({})", list.join(", ")))
        };
        Ok(Some(DiscoveredTable { locator, route, notes }))
    }

    /// Scan the whole prefix in one listing (cached per `PrefixScan`).
    pub async fn scan(&self) -> Result<Vec<DiscoveredTable>> {
        self.cache.get_or_try_init(|| self.scan_uncached()).await.cloned()
    }

    async fn scan_uncached(&self) -> Result<Vec<DiscoveredTable>> {
        let tree = self.tree().await?;
        let mut out = vec![];
        for (name, dir) in &tree.dirs {
            if hidden(name) {
                continue;
            }
            if let Some(t) = self.classify_dir(&[], name, dir)? {
                out.push(t);
                continue;
            }
            for (child, sub) in &dir.dirs {
                if hidden(child) {
                    continue;
                }
                if let Some(t) = self.classify_dir(std::slice::from_ref(name), child, sub)? {
                    out.push(t);
                }
            }
        }
        Ok(out)
    }
}

#[async_trait]
impl Catalog for PrefixScan {
    fn kind(&self) -> &'static str {
        "prefix-scan"
    }

    async fn list_namespaces(&self) -> Result<Vec<Vec<String>>> {
        let mut ns: Vec<Vec<String>> = self
            .scan()
            .await?
            .into_iter()
            .map(|t| t.locator.ident.namespace)
            .collect();
        ns.sort();
        ns.dedup();
        Ok(ns)
    }

    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<DiscoveredTable>> {
        Ok(self
            .scan()
            .await?
            .into_iter()
            .filter(|t| t.locator.ident.namespace == namespace)
            .collect())
    }
}
