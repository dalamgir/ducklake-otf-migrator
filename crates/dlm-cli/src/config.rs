//! The TOML config file, `--table` specs, and how flags, environment and
//! file combine into one [`Settings`].
//!
//! ```toml
//! catalog = "postgres:host=db user=lake dbname=lake"   # or sqlite:/path/cat.db
//! metadata_schema = "lake"          # optional (Postgres METADATA_SCHEMA)
//! data_path = "s3://bucket/lake/"
//! spec = "1.1"
//! history = "latest"
//! target_schema = "main"
//! duckdb_bin = "/opt/duckdb/bin/duckdb"
//! reader = "auto"                   # auto | extension | reference | both
//!
//! [caps]                            # overrides of dlm_model::caps::CatalogCaps
//! max_snapshots = 2000000
//!
//! [storage]                         # object_store options (see dlm-storage)
//! aws_region = "eu-west-1"
//!
//! [[tables]]
//! name = "sales.orders"             # source identifier (namespace.table)
//! format = "iceberg"                # iceberg | delta | hudi | hive | auto
//! location = "s3://bucket/warehouse/sales/orders"
//! metadata = "s3://.../metadata/00012-....metadata.json"   # optional (Iceberg)
//! target = "sales.orders"           # optional DuckLake schema.table
//! ```
//!
//! Secrets never belong in the file's `catalog` when it is shared: use the
//! `DLM_CATALOG` environment variable or a libpq service file instead.

use crate::args::{CatalogArgs, ReaderChoice, TableArgs};
use anyhow::{Context, Result, anyhow, bail};
use dlm_model::caps::CatalogCaps;
use dlm_model::ids::{ObjectUrl, TableIdent};
use dlm_model::reader::HistoryPolicy;
use dlm_model::spec::SpecVersion;
use dlm_model::table::{SourceFormat, TableLocator};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigFile {
    pub catalog: Option<String>,
    pub metadata_schema: Option<String>,
    pub ledger_schema: Option<String>,
    pub data_path: Option<String>,
    pub spec: Option<String>,
    pub history: Option<String>,
    pub target_schema: Option<String>,
    pub duckdb_bin: Option<PathBuf>,
    pub reader: Option<String>,
    pub rollback_window: Option<String>,
    #[serde(default)]
    pub skip_stats_columns: Vec<String>,
    pub caps: Option<CatalogCaps>,
    #[serde(default)]
    pub storage: BTreeMap<String, String>,
    #[serde(default)]
    pub tables: Vec<TableEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableEntry {
    pub name: String,
    #[serde(default = "auto_format")]
    pub format: String,
    pub location: String,
    pub metadata: Option<String>,
    pub target: Option<String>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

fn auto_format() -> String {
    "auto".into()
}

impl ConfigFile {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let Some(path) = path else {
            return Ok(ConfigFile::default());
        };
        let text = std::fs::read_to_string(path).with_context(|| format!("reading config {}", path.display()))?;
        toml::from_str(&text).with_context(|| format!("parsing config {}", path.display()))
    }
}

/// Parse `<name>=<format>:<location>[,metadata=<url>][,target=<schema.table>][,<key>=<value>...]`.
/// Keys other than `metadata` and `target` become locator properties.
pub fn parse_table_spec(spec: &str) -> Result<TableEntry> {
    let (name, rest) = spec
        .split_once('=')
        .ok_or_else(|| anyhow!("table spec '{spec}': expected <name>=<format>:<location>"))?;
    let (format, rest) = rest
        .split_once(':')
        .ok_or_else(|| anyhow!("table spec '{spec}': expected <format>:<location> after '='"))?;
    // Options are `,key=value` segments whose key is a plain identifier;
    // anything else stays part of the location (commas in paths are rare
    // but legal).
    let mut parts = rest.split(',');
    let mut location = parts.next().unwrap_or_default().to_string();
    let mut entry = TableEntry {
        name: name.trim().to_string(),
        format: format.trim().to_ascii_lowercase(),
        ..Default::default()
    };
    for p in parts {
        match p.split_once('=') {
            Some((k, v)) if !k.is_empty() && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.') => {
                match k {
                    "metadata" => entry.metadata = Some(v.to_string()),
                    "target" => entry.target = Some(v.to_string()),
                    _ => {
                        entry.properties.insert(k.to_string(), v.to_string());
                    }
                }
            }
            _ => {
                location.push(',');
                location.push_str(p);
            }
        }
    }
    if location.trim().is_empty() {
        bail!("table spec '{spec}': empty location");
    }
    if entry.name.is_empty() {
        bail!("table spec '{spec}': empty name");
    }
    entry.location = location;
    Ok(entry)
}

fn parse_format(s: &str) -> Result<Option<SourceFormat>> {
    Ok(Some(match s {
        "iceberg" => SourceFormat::Iceberg,
        "delta" => SourceFormat::Delta,
        "hudi" => SourceFormat::Hudi,
        "hive" => SourceFormat::Hive,
        "auto" | "" => return Ok(None),
        other => bail!("unknown table format '{other}' (iceberg, delta, hudi, hive, auto)"),
    }))
}

/// Turn a local path or URL into an [`ObjectUrl`]; relative paths are made
/// absolute against the working directory.
pub fn object_url(raw: &str) -> Result<ObjectUrl> {
    let raw = raw.trim();
    if raw.contains("://") || raw.starts_with('/') || raw.starts_with("file:") {
        return ObjectUrl::parse(raw).map_err(|e| anyhow!("{e}"));
    }
    let abs = std::env::current_dir()?.join(raw);
    ObjectUrl::parse(&abs.to_string_lossy()).map_err(|e| anyhow!("{e}"))
}

/// One source table to migrate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSpec {
    pub locator: TableLocator,
    /// `None` until detected (format `auto`).
    pub format: Option<SourceFormat>,
    pub target_schema: String,
    pub target_table: String,
}

impl TableSpec {
    pub fn source_name(&self) -> String {
        self.locator.ident.to_string()
    }
    pub fn target(&self) -> String {
        format!("{}.{}", self.target_schema, self.target_table)
    }
}

fn split_target(t: &str, default_schema: &str) -> (String, String) {
    match t.rsplit_once('.') {
        Some((s, n)) => (s.to_string(), n.to_string()),
        None => (default_schema.to_string(), t.to_string()),
    }
}

/// Resolve table entries (config file first, then `--table` flags) into
/// specs, applying renames and `--only`.
pub fn resolve_tables(
    file: &ConfigFile,
    args: &TableArgs,
    target_schema: &str,
    renames: &[String],
) -> Result<Vec<TableSpec>> {
    let mut entries = file.tables.clone();
    for t in &args.tables {
        entries.push(parse_table_spec(t)?);
    }
    let mut rename_map = BTreeMap::new();
    for r in renames {
        let (src, dst) = r
            .split_once('=')
            .ok_or_else(|| anyhow!("--rename '{r}': expected <source name>=<schema.table>"))?;
        rename_map.insert(src.trim().to_string(), dst.trim().to_string());
    }
    let mut out = Vec::new();
    for e in entries {
        let format = parse_format(&e.format)?;
        let mut segs: Vec<String> = e.name.split('.').map(str::to_string).collect();
        let name = segs.pop().unwrap_or_default();
        let ident = TableIdent::new(segs, name.clone());
        let location = object_url(&e.location)?;
        let mut locator = TableLocator::new(ident, format.unwrap_or(SourceFormat::Iceberg), location);
        locator.metadata_location = e.metadata.as_deref().map(object_url).transpose()?;
        locator.properties = e.properties.clone();
        let target = rename_map.get(&e.name).cloned().or(e.target.clone());
        let (ts, tt) = match target {
            Some(t) => split_target(&t, target_schema),
            None => (target_schema.to_string(), name),
        };
        out.push(TableSpec {
            locator,
            format,
            target_schema: ts,
            target_table: tt,
        });
    }
    if !args.only.is_empty() {
        out.retain(|t| args.only.iter().any(|o| *o == t.source_name() || *o == t.target()));
    }
    Ok(out)
}

/// Catalog-related settings after merging flags, environment and file.
#[derive(Debug, Clone)]
pub struct CatalogSettings {
    pub catalog: Option<String>,
    pub metadata_schema: Option<String>,
    pub ledger_schema: Option<String>,
    pub data_path: Option<String>,
    /// `None`: the catalog's spec, or 1.1 for a new catalog.
    pub spec: Option<SpecVersion>,
}

impl CatalogSettings {
    pub fn resolve(args: &CatalogArgs, file: &ConfigFile) -> Result<Self> {
        let spec = match args.spec.clone().or(file.spec.clone()) {
            Some(s) => Some(s.parse::<SpecVersion>().map_err(|e| anyhow!(e))?),
            None => None,
        };
        let metadata_schema = args.metadata_schema.clone().or(file.metadata_schema.clone());
        let ledger_schema = args
            .ledger_schema
            .clone()
            .or(file.ledger_schema.clone())
            .or_else(|| metadata_schema.as_ref().map(|m| format!("{m}_dlm")));
        Ok(CatalogSettings {
            catalog: args.catalog.clone().or(file.catalog.clone()),
            metadata_schema,
            ledger_schema,
            data_path: args.data_path.clone().or(file.data_path.clone()),
            spec,
        })
    }

    pub fn catalog_url(&self) -> Result<&str> {
        self.catalog
            .as_deref()
            .ok_or_else(|| anyhow!("no catalog given: use --catalog, DLM_CATALOG or `catalog` in the config file"))
    }
}

pub fn parse_history(s: Option<&str>) -> Result<HistoryPolicy> {
    let policy = match s {
        None => HistoryPolicy::Latest,
        Some(s) => s.parse::<HistoryPolicy>().map_err(|e| anyhow!(e))?,
    };
    if policy != HistoryPolicy::Latest {
        bail!(
            "history policy '{}' arrives in milestone 3; milestone 1 migrates the latest state only (--history latest)",
            s.unwrap_or_default()
        );
    }
    Ok(policy)
}

pub fn parse_reader(flag: Option<ReaderChoice>, file: &ConfigFile) -> Result<ReaderChoice> {
    if let Some(r) = flag {
        return Ok(r);
    }
    Ok(match file.reader.as_deref() {
        None | Some("auto") => ReaderChoice::Auto,
        Some("extension") => ReaderChoice::Extension,
        Some("reference") => ReaderChoice::Reference,
        Some("both") => ReaderChoice::Both,
        Some(o) => bail!("unknown reader '{o}' (auto, extension, reference, both)"),
    })
}

/// The password in a catalog URL, to scrub it from anything printed.
pub fn catalog_secret(url: &str) -> Option<String> {
    let s = url.trim();
    let s = s.strip_prefix("ducklake:").unwrap_or(s);
    let dsn = s
        .strip_prefix("postgresql:")
        .or_else(|| s.strip_prefix("postgres:"))
        .unwrap_or(s);
    let dsn = dsn.trim_start_matches("//");
    if s.contains("://") {
        let auth = dsn.split(['/', '?']).next()?.rsplit_once('@')?.0;
        return auth
            .split_once(':')
            .map(|(_, p)| p.to_string())
            .filter(|p| !p.is_empty());
    }
    let idx = dsn.find("password")?;
    let rest = dsn[idx + "password".len()..]
        .trim_start()
        .strip_prefix('=')?
        .trim_start();
    let pw = if let Some(q) = rest.strip_prefix('\'') {
        q.split('\'').next().unwrap_or("").to_string()
    } else {
        rest.split_whitespace().next().unwrap_or("").to_string()
    };
    (!pw.is_empty()).then_some(pw)
}

/// Replace `secret` with `***`.
pub fn scrub(s: &str, secret: Option<&str>) -> String {
    match secret {
        Some(p) if !p.is_empty() => s.replace(p, "***"),
        _ => s.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_table_specs() {
        let e = parse_table_spec(
            "sales.orders=iceberg:file:///tmp/w/orders,metadata=file:///tmp/w/orders/metadata/v3.metadata.json,target=lake.o",
        )
        .unwrap();
        assert_eq!(e.name, "sales.orders");
        assert_eq!(e.format, "iceberg");
        assert_eq!(e.location, "file:///tmp/w/orders");
        assert_eq!(
            e.metadata.as_deref(),
            Some("file:///tmp/w/orders/metadata/v3.metadata.json")
        );
        assert_eq!(e.target.as_deref(), Some("lake.o"));
        let e = parse_table_spec("t=delta:s3://b/a,b/c,aws_region=eu").unwrap();
        assert_eq!(e.location, "s3://b/a,b/c");
        assert_eq!(e.properties["aws_region"], "eu");
        assert!(parse_table_spec("t").is_err());
        assert!(parse_table_spec("t=iceberg").is_err());
    }

    #[test]
    fn resolves_targets_renames_and_only() {
        let file: ConfigFile = toml::from_str(
            r#"
            catalog = "sqlite:/tmp/c.db"
            [[tables]]
            name = "db.a"
            format = "iceberg"
            location = "/tmp/a"
            [[tables]]
            name = "b"
            location = "/tmp/b"
            target = "x.bb"
            "#,
        )
        .unwrap();
        let args = TableArgs {
            tables: vec!["db.c=delta:/tmp/c".into()],
            only: vec![],
        };
        let t = resolve_tables(&file, &args, "main", &["db.c=cc".into()]).unwrap();
        assert_eq!(t.len(), 3);
        assert_eq!(t[0].target(), "main.a");
        assert_eq!(t[0].locator.ident.namespace, vec!["db".to_string()]);
        assert_eq!(t[0].locator.location.as_str(), "file:///tmp/a");
        assert_eq!(t[1].format, None);
        assert_eq!(t[1].target(), "x.bb");
        assert_eq!(t[2].target(), "main.cc");
        assert_eq!(t[2].format, Some(SourceFormat::Delta));
        let only = TableArgs {
            tables: vec![],
            only: vec!["x.bb".into()],
        };
        assert_eq!(resolve_tables(&file, &only, "main", &[]).unwrap().len(), 1);
        assert!(toml::from_str::<ConfigFile>("bogus = 1").is_err());
    }

    #[test]
    fn finds_and_scrubs_passwords() {
        let u = "postgres:host=h user=u password=s3cret dbname=d";
        assert_eq!(catalog_secret(u).as_deref(), Some("s3cret"));
        assert_eq!(
            catalog_secret("postgres:host=h password='a b' user=u").as_deref(),
            Some("a b")
        );
        assert_eq!(
            catalog_secret("postgresql://u:hunter2@h:5432/d").as_deref(),
            Some("hunter2")
        );
        assert_eq!(catalog_secret("sqlite:/tmp/x.db"), None);
        assert_eq!(scrub("x s3cret y", Some("s3cret")), "x *** y");
    }

    #[test]
    fn history_and_spec() {
        assert_eq!(parse_history(None).unwrap(), HistoryPolicy::Latest);
        assert!(parse_history(Some("full")).is_err());
        assert!(parse_history(Some("bogus")).is_err());
        let s = CatalogSettings::resolve(
            &CatalogArgs {
                spec: Some("1.0".into()),
                metadata_schema: Some("m".into()),
                ..Default::default()
            },
            &ConfigFile::default(),
        )
        .unwrap();
        assert_eq!(s.spec, Some(SpecVersion::V1_0));
        assert_eq!(s.ledger_schema.as_deref(), Some("m_dlm"));
        assert!(
            CatalogSettings::resolve(
                &CatalogArgs {
                    spec: Some("2.0".into()),
                    ..Default::default()
                },
                &ConfigFile::default()
            )
            .is_err()
        );
    }
}
