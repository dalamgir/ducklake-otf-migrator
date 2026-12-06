//! Hive Metastore over Thrift: get_all_databases, get_all_tables,
//! get_table (get_table_req on Hive 4, where the old call is gone),
//! get_partition_names and get_partitions_by_names.
//!
//! The client is hand-written on the `thrift` crate's binary protocol for
//! exactly these calls, reading only the fields we use and skipping the rest.
//! Field ids and call signatures come from Hive's IDL,
//! standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift
//! (apache/hive a1c2454): `struct FieldSchema` (1 name, 2 type, 3 comment),
//! `SerDeInfo` (2 serializationLib, 3 parameters), `StorageDescriptor`
//! (1 cols, 2 location, 3 inputFormat, 7 serdeInfo, 10 parameters), `Table`
//! (1 tableName, 2 dbName, 7 sd, 8 partitionKeys, 9 parameters, 12
//! tableType), `Partition` (1 values, 6 sd), `GetTableRequest` (1 dbName, 2
//! tblName), `GetTableResult` (1 table), `MetaException` /
//! `NoSuchObjectException` (1 message). Generating the whole IDL would pull
//! ~200 service methods for five calls.
//!
//! Transport: plain TCP with the buffered transport (HMS's default) or the
//! framed transport (`hive.metastore.thrift.framed.transport.enabled`).
//! SASL/Kerberos is not supported.

use crate::classify::{CatalogTableInfo, classify_info, discovered_from_catalog};
use crate::hive_types::HiveColumn;
use crate::{Catalog, DiscoveredTable, RawPartition, Route, typed_partitions};
use async_trait::async_trait;
use dlm_model::ids::TableIdent;
use dlm_model::table::SourceFormat;
use dlm_model::{DlmError, Result};
use dlm_storage::Storage;
use std::collections::BTreeMap;
use std::io::{BufReader, BufWriter, Cursor, Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use thrift::protocol::{
    TBinaryInputProtocol, TBinaryOutputProtocol, TFieldIdentifier, TInputProtocol, TListIdentifier, TMessageIdentifier,
    TMessageType, TOutputProtocol, TStructIdentifier, TType,
};

/// Partitions fetched per get_partitions_by_names call.
pub const PARTITION_BATCH: usize = 500;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HmsStorageDescriptor {
    pub cols: Vec<HiveColumn>,
    pub location: Option<String>,
    pub input_format: Option<String>,
    pub serde_library: Option<String>,
    pub serde_parameters: BTreeMap<String, String>,
    pub parameters: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HmsTable {
    pub db_name: String,
    pub table_name: String,
    pub table_type: Option<String>,
    pub sd: HmsStorageDescriptor,
    pub partition_keys: Vec<HiveColumn>,
    pub parameters: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HmsPartition {
    pub values: Vec<String>,
    pub sd: HmsStorageDescriptor,
}

impl HmsTable {
    pub fn info(&self) -> CatalogTableInfo {
        CatalogTableInfo {
            table_type: self.table_type.clone(),
            parameters: self.parameters.clone(),
            input_format: self.sd.input_format.clone(),
            serde_library: self.sd.serde_library.clone(),
            serde_parameters: self.sd.serde_parameters.clone(),
            location: self.sd.location.clone(),
        }
    }
}

// ------------------------------------------------------------------ decoding

type TResult<T> = thrift::Result<T>;

/// Walk a struct's fields; `f` returns false for fields it didn't consume.
fn read_struct(
    p: &mut dyn TInputProtocol,
    mut f: impl FnMut(&mut dyn TInputProtocol, i16, TType) -> TResult<bool>,
) -> TResult<()> {
    p.read_struct_begin()?;
    loop {
        let fi = p.read_field_begin()?;
        if fi.field_type == TType::Stop {
            break;
        }
        if !f(p, fi.id.unwrap_or(-1), fi.field_type)? {
            p.skip(fi.field_type)?;
        }
        p.read_field_end()?;
    }
    p.read_struct_end()
}

fn read_list<T>(
    p: &mut dyn TInputProtocol,
    mut f: impl FnMut(&mut dyn TInputProtocol) -> TResult<T>,
) -> TResult<Vec<T>> {
    let l = p.read_list_begin()?;
    let mut out = Vec::with_capacity(l.size.max(0) as usize);
    for _ in 0..l.size {
        out.push(f(p)?);
    }
    p.read_list_end()?;
    Ok(out)
}

fn read_string_list(p: &mut dyn TInputProtocol) -> TResult<Vec<String>> {
    read_list(p, |p| p.read_string())
}

fn read_string_map(p: &mut dyn TInputProtocol) -> TResult<BTreeMap<String, String>> {
    let m = p.read_map_begin()?;
    let mut out = BTreeMap::new();
    for _ in 0..m.size {
        let k = p.read_string()?;
        let v = p.read_string()?;
        out.insert(k, v);
    }
    p.read_map_end()?;
    Ok(out)
}

fn read_field_schema(p: &mut dyn TInputProtocol) -> TResult<HiveColumn> {
    let mut c = HiveColumn::new("", "string");
    read_struct(p, |p, id, t| {
        Ok(match (id, t) {
            (1, TType::String) => {
                c.name = p.read_string()?.to_ascii_lowercase();
                true
            }
            (2, TType::String) => {
                c.ty = p.read_string()?;
                true
            }
            (3, TType::String) => {
                c.comment = Some(p.read_string()?);
                true
            }
            _ => false,
        })
    })?;
    Ok(c)
}

fn read_sd(p: &mut dyn TInputProtocol) -> TResult<HmsStorageDescriptor> {
    let mut sd = HmsStorageDescriptor::default();
    read_struct(p, |p, id, t| {
        Ok(match (id, t) {
            (1, TType::List) => {
                sd.cols = read_list(p, read_field_schema)?;
                true
            }
            (2, TType::String) => {
                sd.location = Some(p.read_string()?);
                true
            }
            (3, TType::String) => {
                sd.input_format = Some(p.read_string()?);
                true
            }
            (7, TType::Struct) => {
                read_struct(p, |p, id, t| {
                    Ok(match (id, t) {
                        (2, TType::String) => {
                            sd.serde_library = Some(p.read_string()?);
                            true
                        }
                        (3, TType::Map) => {
                            sd.serde_parameters = read_string_map(p)?;
                            true
                        }
                        _ => false,
                    })
                })?;
                true
            }
            (10, TType::Map) => {
                sd.parameters = read_string_map(p)?;
                true
            }
            _ => false,
        })
    })?;
    Ok(sd)
}

/// Decode a Thrift `Table` struct.
pub fn read_table(p: &mut dyn TInputProtocol) -> TResult<HmsTable> {
    let mut t = HmsTable::default();
    read_struct(p, |p, id, ty| {
        Ok(match (id, ty) {
            (1, TType::String) => {
                t.table_name = p.read_string()?;
                true
            }
            (2, TType::String) => {
                t.db_name = p.read_string()?;
                true
            }
            (7, TType::Struct) => {
                t.sd = read_sd(p)?;
                true
            }
            (8, TType::List) => {
                t.partition_keys = read_list(p, read_field_schema)?;
                true
            }
            (9, TType::Map) => {
                t.parameters = read_string_map(p)?;
                true
            }
            (12, TType::String) => {
                t.table_type = Some(p.read_string()?);
                true
            }
            _ => false,
        })
    })?;
    Ok(t)
}

/// Decode a Thrift `Partition` struct.
pub fn read_partition(p: &mut dyn TInputProtocol) -> TResult<HmsPartition> {
    let mut part = HmsPartition::default();
    read_struct(p, |p, id, t| {
        Ok(match (id, t) {
            (1, TType::List) => {
                part.values = read_string_list(p)?;
                true
            }
            (6, TType::Struct) => {
                part.sd = read_sd(p)?;
                true
            }
            _ => false,
        })
    })?;
    Ok(part)
}

/// `MetaException`, `NoSuchObjectException`, ...: field 1 is the message.
fn read_exception(p: &mut dyn TInputProtocol) -> TResult<String> {
    let mut msg = String::new();
    read_struct(p, |p, id, t| {
        Ok(match (id, t) {
            (1, TType::String) => {
                msg = p.read_string()?;
                true
            }
            _ => false,
        })
    })?;
    Ok(msg)
}

/// Read a `<method>_result` struct: field 0 is the success value, the others
/// declared exceptions.
fn read_result<T>(
    p: &mut dyn TInputProtocol,
    method: &str,
    mut success: impl FnMut(&mut dyn TInputProtocol, TType) -> TResult<Option<T>>,
) -> Result<T> {
    let mut out: Option<T> = None;
    let mut exc: Option<String> = None;
    read_struct(p, |p, id, t| {
        if id == 0 {
            if let Some(v) = success(p, t)? {
                out = Some(v);
                return Ok(true);
            }
            return Ok(false);
        }
        if t == TType::Struct {
            exc = Some(format!("exception {id}: {}", read_exception(p)?));
            return Ok(true);
        }
        Ok(false)
    })
    .map_err(|e| thrift_err(method, e))?;
    if let Some(e) = exc {
        return Err(DlmError::Catalog(format!("hms {method}: {e}")));
    }
    out.ok_or_else(|| DlmError::Catalog(format!("hms {method}: reply has no result")))
}

fn thrift_err(method: &str, e: thrift::Error) -> DlmError {
    match &e {
        thrift::Error::Application(a) if a.kind == thrift::ApplicationErrorKind::UnknownMethod => {
            DlmError::Unsupported(format!("hms {method}: {}", a.message))
        }
        _ => DlmError::Catalog(format!("hms {method}: {e}")),
    }
}

// ------------------------------------------------------------------ client

/// A blocking HMS client on one TCP connection.
pub struct HmsClient {
    reader: BufReader<TcpStream>,
    writer: BufWriter<TcpStream>,
    framed: bool,
    seq: i32,
}

impl std::fmt::Debug for HmsClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HmsClient").field("framed", &self.framed).finish()
    }
}

impl HmsClient {
    /// Connect to `host:port`.
    pub fn connect(addr: &str, framed: bool, timeout: Duration) -> Result<Self> {
        let stream = TcpStream::connect(addr).map_err(|e| DlmError::Catalog(format!("hms connect {addr}: {e}")))?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        stream.set_nodelay(true)?;
        Ok(HmsClient {
            reader: BufReader::new(stream.try_clone()?),
            writer: BufWriter::new(stream),
            framed,
            seq: 0,
        })
    }

    fn call<T>(
        &mut self,
        method: &str,
        args: impl FnOnce(&mut dyn TOutputProtocol) -> TResult<()>,
        result: impl FnOnce(&mut dyn TInputProtocol) -> Result<T>,
    ) -> Result<T> {
        self.seq = self.seq.wrapping_add(1);
        let mut buf: Vec<u8> = Vec::new();
        {
            let mut o = TBinaryOutputProtocol::new(&mut buf, true);
            o.write_message_begin(&TMessageIdentifier::new(method, TMessageType::Call, self.seq))
                .and_then(|_| o.write_struct_begin(&TStructIdentifier::new(format!("{method}_args"))))
                .and_then(|_| args(&mut o))
                .and_then(|_| o.write_field_stop())
                .and_then(|_| o.write_struct_end())
                .and_then(|_| o.write_message_end())
                .map_err(|e| thrift_err(method, e))?;
        }
        if self.framed {
            self.writer.write_all(&(buf.len() as u32).to_be_bytes())?;
        }
        self.writer.write_all(&buf)?;
        self.writer.flush()?;

        if self.framed {
            let mut len = [0u8; 4];
            self.reader.read_exact(&mut len)?;
            let mut frame = vec![0u8; u32::from_be_bytes(len) as usize];
            self.reader.read_exact(&mut frame)?;
            let mut cur = Cursor::new(frame);
            let mut i = TBinaryInputProtocol::new(&mut cur, false);
            read_reply(&mut i, method, result)
        } else {
            let mut i = TBinaryInputProtocol::new(&mut self.reader, false);
            read_reply(&mut i, method, result)
        }
    }

    pub fn get_all_databases(&mut self) -> Result<Vec<String>> {
        self.call(
            "get_all_databases",
            |_| Ok(()),
            |p| read_result(p, "get_all_databases", list_of_strings),
        )
    }

    pub fn get_all_tables(&mut self, db: &str) -> Result<Vec<String>> {
        self.call(
            "get_all_tables",
            |o| write_string_field(o, "db_name", 1, db),
            |p| read_result(p, "get_all_tables", list_of_strings),
        )
    }

    /// `get_table(db, tbl)`; on servers without it (Hive 4),
    /// `get_table_req(GetTableRequest{dbName, tblName})`.
    pub fn get_table(&mut self, db: &str, table: &str) -> Result<HmsTable> {
        let legacy = self.call(
            "get_table",
            |o| {
                write_string_field(o, "dbname", 1, db)?;
                write_string_field(o, "tbl_name", 2, table)
            },
            |p| read_result(p, "get_table", table_value),
        );
        match legacy {
            Err(DlmError::Unsupported(_)) => self.call(
                "get_table_req",
                |o| {
                    o.write_field_begin(&TFieldIdentifier::new("req", TType::Struct, 1))?;
                    o.write_struct_begin(&TStructIdentifier::new("GetTableRequest"))?;
                    write_string_field(o, "dbName", 1, db)?;
                    write_string_field(o, "tblName", 2, table)?;
                    o.write_field_stop()?;
                    o.write_struct_end()?;
                    o.write_field_end()
                },
                |p| {
                    read_result(p, "get_table_req", |p, t| {
                        if t != TType::Struct {
                            return Ok(None);
                        }
                        let mut table = None;
                        read_struct(p, |p, id, t| {
                            if id == 1 && t == TType::Struct {
                                table = Some(read_table(p)?);
                                return Ok(true);
                            }
                            Ok(false)
                        })?;
                        Ok(table)
                    })
                },
            ),
            other => other,
        }
    }

    pub fn get_partition_names(&mut self, db: &str, table: &str) -> Result<Vec<String>> {
        self.call(
            "get_partition_names",
            |o| {
                write_string_field(o, "db_name", 1, db)?;
                write_string_field(o, "tbl_name", 2, table)?;
                o.write_field_begin(&TFieldIdentifier::new("max_parts", TType::I16, 3))?;
                o.write_i16(-1)?;
                o.write_field_end()
            },
            |p| read_result(p, "get_partition_names", list_of_strings),
        )
    }

    pub fn get_partitions_by_names(&mut self, db: &str, table: &str, names: &[String]) -> Result<Vec<HmsPartition>> {
        self.call(
            "get_partitions_by_names",
            |o| {
                write_string_field(o, "db_name", 1, db)?;
                write_string_field(o, "tbl_name", 2, table)?;
                o.write_field_begin(&TFieldIdentifier::new("names", TType::List, 3))?;
                o.write_list_begin(&TListIdentifier::new(TType::String, names.len() as i32))?;
                for n in names {
                    o.write_string(n)?;
                }
                o.write_list_end()?;
                o.write_field_end()
            },
            |p| {
                read_result(p, "get_partitions_by_names", |p, t| {
                    if t != TType::List {
                        return Ok(None);
                    }
                    read_list(p, read_partition).map(Some)
                })
            },
        )
    }

    /// Every partition of a table, in batches of [`PARTITION_BATCH`].
    pub fn all_partitions(&mut self, db: &str, table: &str) -> Result<Vec<HmsPartition>> {
        let names = self.get_partition_names(db, table)?;
        let mut out = Vec::with_capacity(names.len());
        for chunk in names.chunks(PARTITION_BATCH) {
            out.extend(self.get_partitions_by_names(db, table, chunk)?);
        }
        Ok(out)
    }
}

fn write_string_field(o: &mut dyn TOutputProtocol, name: &str, id: i16, v: &str) -> TResult<()> {
    o.write_field_begin(&TFieldIdentifier::new(name, TType::String, id))?;
    o.write_string(v)?;
    o.write_field_end()
}

fn list_of_strings(p: &mut dyn TInputProtocol, t: TType) -> TResult<Option<Vec<String>>> {
    if t != TType::List {
        return Ok(None);
    }
    read_string_list(p).map(Some)
}

fn table_value(p: &mut dyn TInputProtocol, t: TType) -> TResult<Option<HmsTable>> {
    if t != TType::Struct {
        return Ok(None);
    }
    read_table(p).map(Some)
}

fn read_reply<T>(
    i: &mut dyn TInputProtocol,
    method: &str,
    result: impl FnOnce(&mut dyn TInputProtocol) -> Result<T>,
) -> Result<T> {
    let m = i.read_message_begin().map_err(|e| thrift_err(method, e))?;
    if m.message_type == TMessageType::Exception {
        let a = thrift::Error::read_application_error_from_in_protocol(i).map_err(|e| thrift_err(method, e))?;
        let _ = i.read_message_end();
        return Err(thrift_err(method, thrift::Error::Application(a)));
    }
    if m.name != method {
        return Err(DlmError::Catalog(format!(
            "hms {method}: reply is for '{}' (out of sync)",
            m.name
        )));
    }
    let out = result(i)?;
    i.read_message_end().map_err(|e| thrift_err(method, e))?;
    Ok(out)
}

// ------------------------------------------------------------------ catalog

/// Lists a Hive Metastore. Read-only.
pub struct HiveMetastoreCatalog {
    addr: String,
    framed: bool,
    timeout: Duration,
    probe: Option<Arc<Storage>>,
    conn: Arc<Mutex<Option<HmsClient>>>,
}

impl std::fmt::Debug for HiveMetastoreCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HiveMetastoreCatalog")
            .field("addr", &self.addr)
            .finish()
    }
}

impl HiveMetastoreCatalog {
    /// `addr` is `host:port` (default HMS port 9083); a `thrift://` prefix is accepted.
    pub fn new(addr: impl Into<String>) -> Self {
        let addr: String = addr.into();
        HiveMetastoreCatalog {
            addr: addr.trim_start_matches("thrift://").to_string(),
            framed: false,
            timeout: Duration::from_secs(60),
            probe: None,
            conn: Arc::new(Mutex::new(None)),
        }
    }

    pub fn framed(mut self, framed: bool) -> Self {
        self.framed = framed;
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Probe each plain Hive table's location for Delta/Hudi/Iceberg markers.
    pub fn with_marker_probe(mut self, storage: Arc<Storage>) -> Self {
        self.probe = Some(storage);
        self
    }

    /// Run `f` on the connection in a blocking task; a failed call drops the
    /// connection so the next one reconnects.
    async fn with_client<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut HmsClient) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let conn = self.conn.clone();
        let (addr, framed, timeout) = (self.addr.clone(), self.framed, self.timeout);
        tokio::task::spawn_blocking(move || {
            let mut guard = conn
                .lock()
                .map_err(|_| DlmError::other("hms connection lock poisoned"))?;
            if guard.is_none() {
                *guard = Some(HmsClient::connect(&addr, framed, timeout)?);
            }
            let r = f(guard.as_mut().expect("connected"));
            if matches!(r, Err(DlmError::Io(_))) {
                *guard = None;
            }
            r
        })
        .await
        .map_err(DlmError::other)?
    }
}

#[async_trait]
impl Catalog for HiveMetastoreCatalog {
    fn kind(&self) -> &'static str {
        "hms"
    }

    async fn list_namespaces(&self) -> Result<Vec<Vec<String>>> {
        let dbs = self.with_client(|c| c.get_all_databases()).await?;
        Ok(dbs.into_iter().map(|d| vec![d]).collect())
    }

    async fn list_tables(&self, namespace: &[String]) -> Result<Vec<DiscoveredTable>> {
        let db = namespace.join(".");
        let fetched = {
            let db = db.clone();
            self.with_client(move |c| {
                let mut out = vec![];
                let mut failed = vec![];
                for name in c.get_all_tables(&db)? {
                    // A table dropped between the listing and get_table
                    // answers NoSuchObjectException: skip it, keep going.
                    let t = match c.get_table(&db, &name) {
                        Ok(t) => t,
                        Err(DlmError::Catalog(m)) => {
                            failed.push((name, m));
                            continue;
                        }
                        Err(e) => return Err(e),
                    };
                    let (format, route, _) = classify_info(&t.info());
                    let parts = if format == SourceFormat::Hive
                        && !matches!(route, Route::Skip(_))
                        && !t.partition_keys.is_empty()
                    {
                        c.all_partitions(&db, &name)?
                    } else {
                        vec![]
                    };
                    out.push((t, parts));
                }
                Ok((out, failed))
            })
            .await?
        };
        let (fetched, failed) = fetched;
        let mut out = vec![];
        for (t, parts) in fetched {
            out.push(discovered_from_hms(&t, parts, self.probe.as_deref()).await?);
        }
        for (name, err) in failed {
            out.push(DiscoveredTable {
                locator: dlm_model::table::TableLocator::new(
                    TableIdent::new([db.clone()], name),
                    SourceFormat::Hive,
                    dlm_model::ids::ObjectUrl::parse("file:///")?,
                ),
                route: Route::Skip(format!("get_table failed: {err}")),
                notes: vec![],
            });
        }
        Ok(out)
    }
}

/// Map an HMS table and its partitions to a discovered table.
pub async fn discovered_from_hms(
    t: &HmsTable,
    parts: Vec<HmsPartition>,
    probe: Option<&Storage>,
) -> Result<DiscoveredTable> {
    let db = if t.db_name.is_empty() { "default" } else { &t.db_name };
    let ident = TableIdent::new([db.to_string()], t.table_name.clone());
    let mut d = discovered_from_catalog(ident, &t.info(), &t.sd.cols, &t.partition_keys, "hms", probe).await?;
    if d.locator.format == SourceFormat::Hive && !matches!(d.route, Route::Skip(_)) {
        let raw = parts
            .into_iter()
            .map(|p| RawPartition {
                values: p.values,
                location: p.sd.location.unwrap_or_default(),
                input_format: p.sd.input_format,
            })
            .collect();
        let mut notes = vec![];
        d.locator.hive_partitions = Some(typed_partitions(&t.partition_keys, raw, &mut notes));
        d.notes.extend(notes);
    }
    Ok(d)
}
