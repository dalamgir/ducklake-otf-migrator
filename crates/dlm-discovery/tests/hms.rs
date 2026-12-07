//! HMS Thrift client against a fake metastore speaking the binary protocol.
//!
//! The fake server encodes replies with its own writer written from
//! hive_metastore.thrift (apache/hive a1c2454), filling every field of
//! `Table`, `StorageDescriptor` and `Partition` up to the ones the client
//! reads, including fields it must skip (owner, createTime, outputFormat,
//! numBuckets, bucketCols, sortCols, skewedInfo, privileges, ...).
//! `tests/fixtures/hms/table_orders.bin` is one such `Table` struct,
//! serialized; regenerate it with
//! `cargo test -p dlm-discovery --test hms -- --ignored regenerate`.

use dlm_discovery::hms::{HiveMetastoreCatalog, HmsClient, read_table};
use dlm_discovery::{Catalog, DiscoverOptions, Route, discover_all, props};
use dlm_model::table::SourceFormat;
use dlm_model::value::Value;
use std::collections::BTreeMap;
use std::io::{BufReader, BufWriter, Cursor, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::time::Duration;
use thrift::protocol::{
    TBinaryInputProtocol, TBinaryOutputProtocol, TFieldIdentifier, TInputProtocol, TListIdentifier, TMapIdentifier,
    TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier, TType,
};

type R = thrift::Result<()>;

// ------------------------------------------------------------------ encoder

fn field(o: &mut dyn TOutputProtocol, name: &str, t: TType, id: i16) -> R {
    o.write_field_begin(&TFieldIdentifier::new(name, t, id))
}

fn s(o: &mut dyn TOutputProtocol, name: &str, id: i16, v: &str) -> R {
    field(o, name, TType::String, id)?;
    o.write_string(v)?;
    o.write_field_end()
}

fn i32f(o: &mut dyn TOutputProtocol, name: &str, id: i16, v: i32) -> R {
    field(o, name, TType::I32, id)?;
    o.write_i32(v)?;
    o.write_field_end()
}

fn map(o: &mut dyn TOutputProtocol, name: &str, id: i16, m: &[(&str, &str)]) -> R {
    field(o, name, TType::Map, id)?;
    o.write_map_begin(&TMapIdentifier::new(TType::String, TType::String, m.len() as i32))?;
    for (k, v) in m {
        o.write_string(k)?;
        o.write_string(v)?;
    }
    o.write_map_end()?;
    o.write_field_end()
}

fn strlist(o: &mut dyn TOutputProtocol, name: &str, id: i16, l: &[&str]) -> R {
    field(o, name, TType::List, id)?;
    o.write_list_begin(&TListIdentifier::new(TType::String, l.len() as i32))?;
    for x in l {
        o.write_string(x)?;
    }
    o.write_list_end()?;
    o.write_field_end()
}

fn cols(o: &mut dyn TOutputProtocol, name: &str, id: i16, c: &[(&str, &str)]) -> R {
    field(o, name, TType::List, id)?;
    o.write_list_begin(&TListIdentifier::new(TType::Struct, c.len() as i32))?;
    for (n, t) in c {
        o.write_struct_begin(&TStructIdentifier::new("FieldSchema"))?;
        s(o, "name", 1, n)?;
        s(o, "type", 2, t)?;
        s(o, "comment", 3, "")?;
        o.write_field_stop()?;
        o.write_struct_end()?;
    }
    o.write_list_end()?;
    o.write_field_end()
}

struct Sd<'a> {
    cols: &'a [(&'a str, &'a str)],
    location: &'a str,
    input: &'a str,
    serde: &'a str,
}

fn sd(o: &mut dyn TOutputProtocol, id: i16, sd: &Sd<'_>) -> R {
    field(o, "sd", TType::Struct, id)?;
    o.write_struct_begin(&TStructIdentifier::new("StorageDescriptor"))?;
    cols(o, "cols", 1, sd.cols)?;
    s(o, "location", 2, sd.location)?;
    s(o, "inputFormat", 3, sd.input)?;
    s(
        o,
        "outputFormat",
        4,
        "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
    )?;
    field(o, "compressed", TType::Bool, 5)?;
    o.write_bool(false)?;
    o.write_field_end()?;
    i32f(o, "numBuckets", 6, -1)?;
    field(o, "serdeInfo", TType::Struct, 7)?;
    o.write_struct_begin(&TStructIdentifier::new("SerDeInfo"))?;
    s(o, "name", 1, "")?;
    s(o, "serializationLib", 2, sd.serde)?;
    map(o, "parameters", 3, &[("serialization.format", "1")])?;
    o.write_field_stop()?;
    o.write_struct_end()?;
    o.write_field_end()?;
    strlist(o, "bucketCols", 8, &[])?;
    // sortCols: list<Order{1: col, 2: order}>
    field(o, "sortCols", TType::List, 9)?;
    o.write_list_begin(&TListIdentifier::new(TType::Struct, 1))?;
    o.write_struct_begin(&TStructIdentifier::new("Order"))?;
    s(o, "col", 1, "id")?;
    i32f(o, "order", 2, 1)?;
    o.write_field_stop()?;
    o.write_struct_end()?;
    o.write_list_end()?;
    o.write_field_end()?;
    map(o, "parameters", 10, &[])?;
    // skewedInfo: {1: list<string>, 2: list<list<string>>, 3: map<list<string>,string>}
    field(o, "skewedInfo", TType::Struct, 11)?;
    o.write_struct_begin(&TStructIdentifier::new("SkewedInfo"))?;
    strlist(o, "skewedColNames", 1, &[])?;
    field(o, "skewedColValues", TType::List, 2)?;
    o.write_list_begin(&TListIdentifier::new(TType::List, 0))?;
    o.write_list_end()?;
    o.write_field_end()?;
    field(o, "skewedColValueLocationMaps", TType::Map, 3)?;
    o.write_map_begin(&TMapIdentifier::new(TType::List, TType::String, 0))?;
    o.write_map_end()?;
    o.write_field_end()?;
    o.write_field_stop()?;
    o.write_struct_end()?;
    o.write_field_end()?;
    field(o, "storedAsSubDirectories", TType::Bool, 12)?;
    o.write_bool(false)?;
    o.write_field_end()?;
    o.write_field_stop()?;
    o.write_struct_end()?;
    o.write_field_end()
}

struct TableSpec<'a> {
    db: &'a str,
    name: &'a str,
    sd: Sd<'a>,
    keys: &'a [(&'a str, &'a str)],
    params: &'a [(&'a str, &'a str)],
    table_type: &'a str,
}

fn table(o: &mut dyn TOutputProtocol, t: &TableSpec<'_>) -> R {
    o.write_struct_begin(&TStructIdentifier::new("Table"))?;
    s(o, "tableName", 1, t.name)?;
    s(o, "dbName", 2, t.db)?;
    s(o, "owner", 3, "hive")?;
    i32f(o, "createTime", 4, 1_700_000_000)?;
    i32f(o, "lastAccessTime", 5, 0)?;
    i32f(o, "retention", 6, 0)?;
    sd(o, 7, &t.sd)?;
    cols(o, "partitionKeys", 8, t.keys)?;
    map(o, "parameters", 9, t.params)?;
    s(o, "viewOriginalText", 10, "")?;
    s(o, "viewExpandedText", 11, "")?;
    s(o, "tableType", 12, t.table_type)?;
    // 13: PrincipalPrivilegeSet {1: map<string, list<PrivilegeGrantInfo>>, ...}: empty maps.
    field(o, "privileges", TType::Struct, 13)?;
    o.write_struct_begin(&TStructIdentifier::new("PrincipalPrivilegeSet"))?;
    field(o, "userPrivileges", TType::Map, 1)?;
    o.write_map_begin(&TMapIdentifier::new(TType::String, TType::List, 0))?;
    o.write_map_end()?;
    o.write_field_end()?;
    o.write_field_stop()?;
    o.write_struct_end()?;
    o.write_field_end()?;
    field(o, "temporary", TType::Bool, 14)?;
    o.write_bool(false)?;
    o.write_field_end()?;
    s(o, "catName", 17, "hive")?;
    field(o, "writeId", TType::I64, 19)?;
    o.write_i64(-1)?;
    o.write_field_end()?;
    o.write_field_stop()?;
    o.write_struct_end()
}

fn partition(o: &mut dyn TOutputProtocol, values: &[&str], loc: &str) -> R {
    o.write_struct_begin(&TStructIdentifier::new("Partition"))?;
    strlist(o, "values", 1, values)?;
    s(o, "dbName", 2, "sales")?;
    s(o, "tableName", 3, "orders")?;
    i32f(o, "createTime", 4, 1)?;
    i32f(o, "lastAccessTime", 5, 0)?;
    sd(
        o,
        6,
        &Sd {
            cols: &[("id", "bigint")],
            location: loc,
            input: PARQUET_IN,
            serde: PARQUET_SERDE,
        },
    )?;
    map(o, "parameters", 7, &[("numFiles", "1")])?;
    o.write_field_stop()?;
    o.write_struct_end()
}

const PARQUET_IN: &str = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat";
const PARQUET_SERDE: &str = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe";

fn orders() -> TableSpec<'static> {
    TableSpec {
        db: "sales",
        name: "orders",
        sd: Sd {
            cols: &[("id", "bigint"), ("Amount", "decimal(12,2)"), ("note", "varchar(20)")],
            location: "hdfs://nn:8020/warehouse/sales.db/orders",
            input: PARQUET_IN,
            serde: PARQUET_SERDE,
        },
        keys: &[("dt", "date"), ("hour", "int")],
        params: &[("EXTERNAL", "TRUE"), ("parquet.compression", "SNAPPY")],
        table_type: "EXTERNAL_TABLE",
    }
}

fn tables() -> Vec<TableSpec<'static>> {
    vec![
        orders(),
        TableSpec {
            db: "sales",
            name: "ice",
            sd: Sd {
                cols: &[("id", "bigint")],
                location: "s3a://lake/ice",
                input: "org.apache.iceberg.mr.hive.HiveIcebergInputFormat",
                serde: "org.apache.iceberg.mr.hive.HiveIcebergSerDe",
            },
            keys: &[],
            params: &[
                ("table_type", "ICEBERG"),
                ("metadata_location", "s3a://lake/ice/metadata/00001-x.metadata.json"),
            ],
            table_type: "EXTERNAL_TABLE",
        },
        TableSpec {
            db: "sales",
            name: "acid",
            sd: Sd {
                cols: &[("id", "bigint")],
                location: "hdfs://nn:8020/warehouse/sales.db/acid",
                input: "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
                serde: "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
            },
            keys: &[],
            params: &[("transactional", "true")],
            table_type: "MANAGED_TABLE",
        },
    ]
}

// ------------------------------------------------------------------ fake server

#[derive(Clone, Copy)]
struct ServerOpts {
    framed: bool,
    /// Answer `get_table` with TApplicationException(UNKNOWN_METHOD), as a
    /// Hive 4 metastore does.
    hive4: bool,
}

/// Read the call's argument struct: string fields and string lists by id;
/// for get_table_req, the request struct's strings.
fn read_args(i: &mut dyn TInputProtocol) -> thrift::Result<BTreeMap<i16, Vec<String>>> {
    let mut out = BTreeMap::new();
    i.read_struct_begin()?;
    loop {
        let f = i.read_field_begin()?;
        if f.field_type == TType::Stop {
            break;
        }
        let id = f.id.unwrap();
        match f.field_type {
            TType::String => {
                out.insert(id, vec![i.read_string()?]);
            }
            TType::List => {
                let l = i.read_list_begin()?;
                let v = (0..l.size)
                    .map(|_| i.read_string())
                    .collect::<thrift::Result<Vec<_>>>()?;
                i.read_list_end()?;
                out.insert(id, v);
            }
            TType::Struct => {
                let inner = read_args(i)?;
                for (k, v) in inner {
                    out.insert(100 + k, v);
                }
            }
            t => i.skip(t)?,
        }
        i.read_field_end()?;
    }
    i.read_struct_end()?;
    Ok(out)
}

fn reply(name: &str, seq: i32, opts: ServerOpts, args: &BTreeMap<i16, Vec<String>>) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut o = TBinaryOutputProtocol::new(&mut buf, true);
    let arg = |id: i16| args.get(&id).map(|v| v[0].clone()).unwrap_or_default();
    if name == "get_table" && opts.hive4 {
        o.write_message_begin(&TMessageIdentifier::new(name, TMessageType::Exception, seq))
            .unwrap();
        thrift::Error::write_application_error_to_out_protocol(
            &thrift::ApplicationError::new(
                thrift::ApplicationErrorKind::UnknownMethod,
                "Invalid method name: 'get_table'",
            ),
            &mut o,
        )
        .unwrap();
        o.write_message_end().unwrap();
        return buf;
    }
    o.write_message_begin(&TMessageIdentifier::new(name, TMessageType::Reply, seq))
        .unwrap();
    o.write_struct_begin(&TStructIdentifier::new("result")).unwrap();
    match name {
        "get_all_databases" => strlist(&mut o, "success", 0, &["default", "sales"]).unwrap(),
        "get_all_tables" if arg(1) == "sales" => {
            strlist(&mut o, "success", 0, &["orders", "ice", "acid", "gone"]).unwrap()
        }
        "get_all_tables" => strlist(&mut o, "success", 0, &[]).unwrap(),
        "get_table" | "get_table_req" => {
            let (db, tbl) = if name == "get_table" {
                (arg(1), arg(2))
            } else {
                (arg(101), arg(102))
            };
            match tables().into_iter().find(|t| t.db == db && t.name == tbl) {
                Some(t) if name == "get_table" => {
                    field(&mut o, "success", TType::Struct, 0).unwrap();
                    table(&mut o, &t).unwrap();
                    o.write_field_end().unwrap();
                }
                Some(t) => {
                    field(&mut o, "success", TType::Struct, 0).unwrap();
                    o.write_struct_begin(&TStructIdentifier::new("GetTableResult")).unwrap();
                    field(&mut o, "table", TType::Struct, 1).unwrap();
                    table(&mut o, &t).unwrap();
                    o.write_field_end().unwrap();
                    o.write_field_stop().unwrap();
                    o.write_struct_end().unwrap();
                    o.write_field_end().unwrap();
                }
                None => {
                    // o2: NoSuchObjectException
                    field(&mut o, "o2", TType::Struct, 2).unwrap();
                    o.write_struct_begin(&TStructIdentifier::new("NoSuchObjectException"))
                        .unwrap();
                    s(&mut o, "message", 1, &format!("{db}.{tbl} table not found")).unwrap();
                    o.write_field_stop().unwrap();
                    o.write_struct_end().unwrap();
                    o.write_field_end().unwrap();
                }
            }
        }
        "get_partition_names" => strlist(
            &mut o,
            "success",
            0,
            &[
                "dt=2024-01-01/hour=0",
                "dt=2024-01-01/hour=__HIVE_DEFAULT_PARTITION__",
                "dt=2024-01-02/hour=7",
            ],
        )
        .unwrap(),
        "get_partitions_by_names" => {
            let names = args.get(&3).cloned().unwrap_or_default();
            field(&mut o, "success", TType::List, 0).unwrap();
            o.write_list_begin(&TListIdentifier::new(TType::Struct, names.len() as i32))
                .unwrap();
            for n in &names {
                let vals: Vec<&str> = n.split('/').map(|kv| kv.split_once('=').unwrap().1).collect();
                let loc = if n.ends_with("hour=7") {
                    "s3a://archive/orders/2024-01-02-07".to_string()
                } else {
                    format!("hdfs://nn:8020/warehouse/sales.db/orders/{n}")
                };
                partition(&mut o, &vals, &loc).unwrap();
            }
            o.write_list_end().unwrap();
            o.write_field_end().unwrap();
        }
        other => panic!("unexpected call {other}"),
    }
    o.write_field_stop().unwrap();
    o.write_struct_end().unwrap();
    o.write_message_end().unwrap();
    buf
}

fn serve_conn(stream: TcpStream, opts: ServerOpts, calls: std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut writer = BufWriter::new(stream);
    loop {
        let (name, seq, args) = if opts.framed {
            let mut len = [0u8; 4];
            if reader.read_exact(&mut len).is_err() {
                return;
            }
            let mut frame = vec![0u8; u32::from_be_bytes(len) as usize];
            reader.read_exact(&mut frame).unwrap();
            let mut cur = Cursor::new(frame);
            let mut i = TBinaryInputProtocol::new(&mut cur, true);
            let m = i.read_message_begin().unwrap();
            let a = read_args(&mut i).unwrap();
            (m.name, m.sequence_number, a)
        } else {
            let mut i = TBinaryInputProtocol::new(&mut reader, true);
            let Ok(m) = i.read_message_begin() else { return };
            let a = read_args(&mut i).unwrap();
            i.read_message_end().unwrap();
            (m.name, m.sequence_number, a)
        };
        calls.lock().unwrap().push(name.clone());
        let out = reply(&name, seq, opts, &args);
        if opts.framed {
            writer.write_all(&(out.len() as u32).to_be_bytes()).unwrap();
        }
        writer.write_all(&out).unwrap();
        writer.flush().unwrap();
    }
}

fn start(opts: ServerOpts) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let calls = std::sync::Arc::new(std::sync::Mutex::new(vec![]));
    let c = calls.clone();
    std::thread::spawn(move || {
        for s in l.incoming() {
            let c = c.clone();
            let s = s.unwrap();
            std::thread::spawn(move || serve_conn(s, opts, c));
        }
    });
    (addr, calls)
}

// ------------------------------------------------------------------ tests

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hms/table_orders.bin")
}

fn encode_orders() -> Vec<u8> {
    let mut buf = Vec::new();
    let mut o = TBinaryOutputProtocol::new(&mut buf, true);
    table(&mut o, &orders()).unwrap();
    buf
}

#[test]
#[ignore]
fn regenerate() {
    std::fs::create_dir_all(fixture_path().parent().unwrap()).unwrap();
    std::fs::write(fixture_path(), encode_orders()).unwrap();
}

#[test]
fn decodes_serialized_table_fixture() {
    let bytes = std::fs::read(fixture_path()).unwrap();
    assert_eq!(bytes, encode_orders(), "fixture and encoder drifted; regenerate");
    let mut cur = Cursor::new(bytes);
    let mut i = TBinaryInputProtocol::new(&mut cur, true);
    let t = read_table(&mut i).unwrap();
    assert_eq!(t.db_name, "sales");
    assert_eq!(t.table_name, "orders");
    assert_eq!(t.table_type.as_deref(), Some("EXTERNAL_TABLE"));
    assert_eq!(
        t.sd.location.as_deref(),
        Some("hdfs://nn:8020/warehouse/sales.db/orders")
    );
    assert_eq!(t.sd.input_format.as_deref(), Some(PARQUET_IN));
    assert_eq!(t.sd.serde_library.as_deref(), Some(PARQUET_SERDE));
    assert_eq!(t.sd.serde_parameters["serialization.format"], "1");
    let names: Vec<&str> = t.sd.cols.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "amount", "note"]);
    assert_eq!(t.sd.cols[1].ty, "decimal(12,2)");
    assert_eq!(t.partition_keys.len(), 2);
    assert_eq!(t.parameters["EXTERNAL"], "TRUE");
    // Everything after the struct was consumed: nothing left over.
    let mut rest = vec![];
    cur.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty());
}

async fn check_catalog(opts: ServerOpts) {
    let (addr, calls) = start(opts);
    let hms = HiveMetastoreCatalog::new(format!("thrift://{addr}"))
        .framed(opts.framed)
        .with_timeout(Duration::from_secs(5));
    assert_eq!(
        hms.list_namespaces().await.unwrap(),
        vec![vec!["default".to_string()], vec!["sales".to_string()]]
    );
    // `gone` answers NoSuchObjectException: it is skipped with the reason.
    let r = discover_all(&hms, &DiscoverOptions::default()).await.unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    let names: Vec<String> = r.tables.iter().map(|t| t.locator.ident.to_string()).collect();
    assert_eq!(names, ["sales.orders", "sales.ice", "sales.acid", "sales.gone"]);
    assert!(matches!(&r.tables[3].route, Route::Skip(m) if m.contains("table not found")));
    let o = &r.tables[0];
    assert_eq!(o.locator.hive_partitions.as_ref().unwrap().len(), 3);

    // The client directly.
    let mut c = HmsClient::connect(&addr, opts.framed, Duration::from_secs(5)).unwrap();
    let t = c.get_table("sales", "orders").unwrap();
    let parts = c.all_partitions("sales", "orders").unwrap();
    assert_eq!(parts.len(), 3);
    let d = dlm_discovery::hms::discovered_from_hms(&t, parts, None).await.unwrap();
    assert_eq!(d.locator.format, SourceFormat::Hive);
    assert_eq!(d.route, Route::Read);
    assert_eq!(d.locator.properties[props::DISCOVERED_BY], "hms");
    let hp = d.locator.hive_partitions.as_ref().unwrap();
    assert_eq!(hp[0].values, vec![Value::Date(19723), Value::Int(0)]);
    assert_eq!(hp[1].values[1], Value::Null);
    assert_eq!(hp[2].location.as_str(), "s3://archive/orders/2024-01-02-07");
    assert_eq!(hp[2].values, vec![Value::Date(19724), Value::Int(7)]);

    let ice = c.get_table("sales", "ice").unwrap();
    let d = dlm_discovery::hms::discovered_from_hms(&ice, vec![], None)
        .await
        .unwrap();
    assert_eq!(d.locator.format, SourceFormat::Iceberg);
    assert_eq!(
        d.locator.metadata_location.unwrap().as_str(),
        "s3://lake/ice/metadata/00001-x.metadata.json"
    );
    let acid = c.get_table("sales", "acid").unwrap();
    let d = dlm_discovery::hms::discovered_from_hms(&acid, vec![], None)
        .await
        .unwrap();
    assert!(matches!(d.route, Route::Rewrite(ref r) if r.contains("ACID")));
    let calls = calls.lock().unwrap().clone();
    if opts.hive4 {
        assert!(calls.iter().any(|c| c == "get_table_req"), "{calls:?}");
    } else {
        assert!(!calls.iter().any(|c| c == "get_table_req"), "{calls:?}");
    }
}

#[tokio::test]
async fn buffered_transport() {
    check_catalog(ServerOpts {
        framed: false,
        hive4: false,
    })
    .await;
}

#[tokio::test]
async fn framed_transport_and_hive4_get_table_req_fallback() {
    check_catalog(ServerOpts {
        framed: true,
        hive4: true,
    })
    .await;
}
