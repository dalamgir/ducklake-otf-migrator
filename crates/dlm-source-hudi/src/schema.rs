//! Hudi schemas into the neutral model, without Arrow.
//!
//! Two sources:
//!
//! * The schema-on-read history under `.hoodie/.schema` (Java
//!   `FileBasedInternalSchemaStorageManager`, serialised by `SerDeHelper`):
//!   every `InternalSchema` version with a stable id per column. Those ids
//!   become field ids (`FieldIdSource::Native`), shifted by one because
//!   InternalSchema ids start at 0 and DuckLake column ids start at 1.
//! * The Avro writer schema in commit metadata (`extraMetadata.schema`) or
//!   `hoodie.table.create.schema`, for tables without that history. Field ids
//!   then come from `allocate_field_ids`.
//!
//! `_hoodie_*` meta columns are dropped from both: DuckLake never sees them and
//! a by-name map simply doesn't bind them.

use dlm_model::schema::{DataType, Field, FieldId, TimeUnit};
use dlm_model::table::{NameMap, NameMapEntry};
use dlm_model::{DlmError, Result};
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Prefix of Hudi's meta columns (`_hoodie_commit_time`, `_hoodie_record_key`, ...).
pub const META_PREFIX: &str = "_hoodie_";

/// InternalSchema ids are 0-based; field ids here are `id + ID_OFFSET`.
pub const ID_OFFSET: i64 = 1;

/// One `InternalSchema` version from `.hoodie/.schema`.
#[derive(Debug, Clone, PartialEq)]
pub struct InternalVersion {
    /// `version_id`: the instant time (yyyyMMddHHmmssSSS) as a number.
    pub version_id: i64,
    pub fields: Vec<Field>,
}

/// Parse a serialised history (`{"schemas": [...]}`, SerDeHelper.toJson)
/// into versions sorted oldest first.
pub fn parse_internal_history(bytes: &[u8]) -> Result<Vec<InternalVersion>> {
    if bytes.trim_ascii().is_empty() {
        return Ok(vec![]);
    }
    let v: Json = serde_json::from_slice(bytes)
        .map_err(|e| DlmError::InvalidSource(format!("Hudi .hoodie/.schema history: {e}")))?;
    let schemas = v
        .get("schemas")
        .and_then(Json::as_array)
        .ok_or_else(|| DlmError::InvalidSource("Hudi .hoodie/.schema history: no \"schemas\" array".into()))?;
    let mut out = vec![];
    for s in schemas {
        let version_id = s
            .get("version_id")
            .and_then(Json::as_i64)
            .ok_or_else(|| DlmError::InvalidSource("Hudi .hoodie/.schema: a schema without version_id".into()))?;
        let fields = internal_record_fields(s, true)?;
        out.push(InternalVersion { version_id, fields });
    }
    out.sort_by_key(|v| v.version_id);
    Ok(out)
}

fn bad(msg: impl Into<String>) -> DlmError {
    DlmError::InvalidSource(format!("Hudi InternalSchema: {}", msg.into()))
}

fn internal_record_fields(rec: &Json, top: bool) -> Result<Vec<Field>> {
    let fields = rec
        .get("fields")
        .and_then(Json::as_array)
        .ok_or_else(|| bad("a record without \"fields\""))?;
    let mut out = vec![];
    for f in fields {
        let id = f
            .get("id")
            .and_then(Json::as_i64)
            .ok_or_else(|| bad("a field without \"id\""))?;
        let name = f
            .get("name")
            .and_then(Json::as_str)
            .ok_or_else(|| bad("a field without \"name\""))?;
        if top && name.starts_with(META_PREFIX) {
            continue;
        }
        let optional = f.get("optional").and_then(Json::as_bool).unwrap_or(true);
        let ty = internal_type(
            f.get("type")
                .ok_or_else(|| bad(format!("field '{name}' has no type")))?,
        )?;
        let mut field = Field::new(id + ID_OFFSET, name, ty, optional);
        field.doc = f.get("doc").and_then(Json::as_str).map(str::to_string);
        out.push(field);
    }
    Ok(out)
}

/// SerDeHelper.parseTypeFromJson: primitive types are `Type.toString()`
/// strings, nested ones are objects.
fn internal_type(t: &Json) -> Result<DataType> {
    if let Some(s) = t.as_str() {
        return Ok(internal_primitive(&s.to_ascii_lowercase()));
    }
    let kind = t.get("type").and_then(Json::as_str).unwrap_or("");
    match kind {
        "record" => Ok(DataType::Struct {
            fields: internal_record_fields(t, false)?,
        }),
        "array" => {
            let id = t
                .get("element_id")
                .and_then(Json::as_i64)
                .ok_or_else(|| bad("array without element_id"))?;
            let ty = internal_type(t.get("element").ok_or_else(|| bad("array without element"))?)?;
            let optional = t.get("element_optional").and_then(Json::as_bool).unwrap_or(true);
            Ok(DataType::List {
                element: Box::new(Field::new(id + ID_OFFSET, "element", ty, optional)),
            })
        }
        "map" => {
            let kid = t
                .get("key_id")
                .and_then(Json::as_i64)
                .ok_or_else(|| bad("map without key_id"))?;
            let vid = t
                .get("value_id")
                .and_then(Json::as_i64)
                .ok_or_else(|| bad("map without value_id"))?;
            let kty = internal_type(t.get("key").ok_or_else(|| bad("map without key"))?)?;
            let vty = internal_type(t.get("value").ok_or_else(|| bad("map without value"))?)?;
            let optional = t.get("value_optional").and_then(Json::as_bool).unwrap_or(true);
            Ok(DataType::Map {
                key: Box::new(Field::new(kid + ID_OFFSET, "key", kty, false)),
                value: Box::new(Field::new(vid + ID_OFFSET, "value", vty, optional)),
            })
        }
        other => Err(bad(format!("unknown nested type '{other}'"))),
    }
}

/// Types.java `toString()` values. "timestamp" is Avro timestamp-micros
/// (UTC-adjusted), the local-* ones are not.
fn internal_primitive(s: &str) -> DataType {
    match s {
        "boolean" => DataType::Boolean,
        "int" => DataType::Int32,
        "long" => DataType::Int64,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "date" => DataType::Date,
        "time" | "time-millis" => DataType::Time,
        "timestamp" => DataType::TimestampTz { unit: TimeUnit::Micros },
        "timestamp-millis" => DataType::TimestampTz { unit: TimeUnit::Millis },
        "local-timestamp-micros" => DataType::Timestamp { unit: TimeUnit::Micros },
        "local-timestamp-millis" => DataType::Timestamp { unit: TimeUnit::Millis },
        "string" => DataType::String,
        // parquet-avro writes Avro uuid strings as UTF8 binary, not FIXED[16].
        "uuid" => DataType::String,
        "binary" => DataType::Binary,
        _ => {
            if let Some(n) = s.strip_prefix("fixed[").and_then(|r| r.strip_suffix(']'))
                && let Ok(n) = n.trim().parse()
            {
                return DataType::FixedBinary { length: n };
            }
            if let Some((p, sc)) = parse_decimal(s) {
                return DataType::Decimal {
                    precision: p,
                    scale: sc,
                };
            }
            DataType::Unsupported {
                name: format!("hudi:{s}"),
            }
        }
    }
}

/// `decimal(p, s)`, `decimal_bytes(p, s)`, `decimal_fixed(p, s)[n]`.
fn parse_decimal(s: &str) -> Option<(u8, u8)> {
    let rest = s
        .strip_prefix("decimal_fixed(")
        .or_else(|| s.strip_prefix("decimal_bytes("))
        .or_else(|| s.strip_prefix("decimal("))?;
    let inner = rest.split(')').next()?;
    let (p, sc) = inner.split_once(',')?;
    Some((p.trim().parse().ok()?, sc.trim().parse().ok()?))
}

/// Convert an Avro record schema (JSON) to fields with placeholder ids (0).
/// Meta columns are dropped.
pub fn avro_to_fields(avro: &str) -> Result<Vec<Field>> {
    let v: Json = serde_json::from_str(avro).map_err(|e| DlmError::InvalidSource(format!("Hudi Avro schema: {e}")))?;
    let mut named: HashMap<String, Json> = HashMap::new();
    let (ty, _) = avro_type(&v, &mut named, None)?;
    match ty {
        DataType::Struct { fields } => Ok(fields
            .into_iter()
            .filter(|f| !f.name.starts_with(META_PREFIX))
            .collect()),
        other => Err(DlmError::InvalidSource(format!(
            "Hudi Avro schema is not a record: {other:?}"
        ))),
    }
}

fn avro_bad(msg: impl Into<String>) -> DlmError {
    DlmError::InvalidSource(format!("Hudi Avro schema: {}", msg.into()))
}

/// Returns (type, nullable).
fn avro_type(t: &Json, named: &mut HashMap<String, Json>, ns: Option<&str>) -> Result<(DataType, bool)> {
    match t {
        Json::String(s) => Ok((avro_named_or_primitive(s, named, ns)?, s == "null")),
        Json::Array(branches) => {
            let non_null: Vec<&Json> = branches.iter().filter(|b| b.as_str() != Some("null")).collect();
            let nullable = non_null.len() != branches.len();
            match non_null.as_slice() {
                [one] => Ok((avro_type(one, named, ns)?.0, nullable)),
                [] => Ok((
                    DataType::Unsupported {
                        name: "avro:null".into(),
                    },
                    true,
                )),
                _ => Ok((
                    DataType::Unsupported {
                        name: "avro:union".into(),
                    },
                    nullable,
                )),
            }
        }
        Json::Object(o) => {
            let kind = o
                .get("type")
                .ok_or_else(|| avro_bad("a type object without \"type\""))?;
            let logical = o.get("logicalType").and_then(Json::as_str);
            let own_ns = o.get("namespace").and_then(Json::as_str).or(ns);
            if let Json::String(k) = kind {
                match k.as_str() {
                    "record" => {
                        if let Some(name) = o.get("name").and_then(Json::as_str) {
                            named.insert(full_name(name, own_ns), t.clone());
                            named.insert(name.to_string(), t.clone());
                        }
                        let fields = o
                            .get("fields")
                            .and_then(Json::as_array)
                            .ok_or_else(|| avro_bad("a record without fields"))?;
                        let mut out = vec![];
                        for f in fields {
                            let name = f
                                .get("name")
                                .and_then(Json::as_str)
                                .ok_or_else(|| avro_bad("a field without a name"))?;
                            let (ty, nullable) = avro_type(
                                f.get("type").ok_or_else(|| avro_bad("a field without a type"))?,
                                named,
                                own_ns,
                            )?;
                            let mut field = Field::new(0, name, ty, nullable);
                            field.doc = f.get("doc").and_then(Json::as_str).map(str::to_string);
                            out.push(field);
                        }
                        return Ok((DataType::Struct { fields: out }, false));
                    }
                    "array" => {
                        let (ty, nullable) = avro_type(
                            o.get("items").ok_or_else(|| avro_bad("array without items"))?,
                            named,
                            own_ns,
                        )?;
                        return Ok((
                            DataType::List {
                                element: Box::new(Field::new(0, "element", ty, nullable)),
                            },
                            false,
                        ));
                    }
                    "map" => {
                        let (ty, nullable) = avro_type(
                            o.get("values").ok_or_else(|| avro_bad("map without values"))?,
                            named,
                            own_ns,
                        )?;
                        return Ok((
                            DataType::Map {
                                key: Box::new(Field::new(0, "key", DataType::String, false)),
                                value: Box::new(Field::new(0, "value", ty, nullable)),
                            },
                            false,
                        ));
                    }
                    "enum" => {
                        if let Some(name) = o.get("name").and_then(Json::as_str) {
                            named.insert(full_name(name, own_ns), t.clone());
                        }
                        return Ok((DataType::String, false));
                    }
                    "fixed" => {
                        if let Some(name) = o.get("name").and_then(Json::as_str) {
                            named.insert(full_name(name, own_ns), t.clone());
                        }
                        if logical == Some("decimal") {
                            return Ok((decimal_of(o)?, false));
                        }
                        let size = o.get("size").and_then(Json::as_u64).unwrap_or(0);
                        return Ok((DataType::FixedBinary { length: size as u32 }, false));
                    }
                    prim => {
                        let base = avro_named_or_primitive(prim, named, own_ns)?;
                        let ty = match (prim, logical) {
                            ("int", Some("date")) => DataType::Date,
                            ("int", Some("time-millis")) | ("long", Some("time-micros")) => DataType::Time,
                            ("long", Some("timestamp-millis")) => DataType::TimestampTz { unit: TimeUnit::Millis },
                            ("long", Some("timestamp-micros")) => DataType::TimestampTz { unit: TimeUnit::Micros },
                            ("long", Some("timestamp-nanos")) => DataType::TimestampTz { unit: TimeUnit::Nanos },
                            ("long", Some("local-timestamp-millis")) => DataType::Timestamp { unit: TimeUnit::Millis },
                            ("long", Some("local-timestamp-micros")) => DataType::Timestamp { unit: TimeUnit::Micros },
                            ("long", Some("local-timestamp-nanos")) => DataType::Timestamp { unit: TimeUnit::Nanos },
                            ("bytes", Some("decimal")) => decimal_of(o)?,
                            _ => base,
                        };
                        return Ok((ty, prim == "null"));
                    }
                }
            }
            // {"type": {...}} wrapping a nested definition.
            avro_type(kind, named, own_ns)
        }
        other => Err(avro_bad(format!("unexpected schema node {other}"))),
    }
}

fn full_name(name: &str, ns: Option<&str>) -> String {
    match ns {
        Some(ns) if !name.contains('.') && !ns.is_empty() => format!("{ns}.{name}"),
        _ => name.to_string(),
    }
}

fn decimal_of(o: &serde_json::Map<String, Json>) -> Result<DataType> {
    let p = o
        .get("precision")
        .and_then(Json::as_u64)
        .ok_or_else(|| avro_bad("decimal without precision"))?;
    let s = o.get("scale").and_then(Json::as_u64).unwrap_or(0);
    Ok(DataType::Decimal {
        precision: p as u8,
        scale: s as u8,
    })
}

fn avro_named_or_primitive(s: &str, named: &mut HashMap<String, Json>, ns: Option<&str>) -> Result<DataType> {
    Ok(match s {
        "null" => DataType::Unsupported {
            name: "avro:null".into(),
        },
        "boolean" => DataType::Boolean,
        "int" => DataType::Int32,
        "long" => DataType::Int64,
        "float" => DataType::Float32,
        "double" => DataType::Float64,
        "bytes" => DataType::Binary,
        "string" => DataType::String,
        name => {
            let def = named
                .get(&full_name(name, ns))
                .or_else(|| named.get(name))
                .cloned()
                .ok_or_else(|| avro_bad(format!("unknown named type '{name}'")))?;
            avro_type(&def, named, ns)?.0
        }
    })
}

/// Every field's dotted path (`a`, `a.b`, `l.element`, `m.key`), parents first.
pub fn field_paths(fields: &[Field]) -> Vec<(String, FieldId)> {
    fn walk(prefix: &str, f: &Field, out: &mut Vec<(String, FieldId)>) {
        let p = if prefix.is_empty() {
            f.name.clone()
        } else {
            format!("{prefix}.{}", f.name)
        };
        out.push((p.clone(), f.id));
        for c in f.children() {
            walk(&p, c, out);
        }
    }
    let mut out = vec![];
    for f in fields {
        walk("", f, &mut out);
    }
    out
}

/// The by-name binding for a file written under `fields`: physical name
/// (the name at write time) → field id. No partition entries: Hudi keeps
/// partition columns in its base files.
pub fn name_map(fields: &[Field]) -> NameMap {
    fn entry(f: &Field) -> NameMapEntry {
        NameMapEntry {
            source_name: f.physical().to_string(),
            field_id: f.id,
            is_partition: false,
            children: f.children().into_iter().map(entry).collect(),
        }
    }
    NameMap {
        entries: fields.iter().map(entry).collect(),
    }
}

/// A rename-shaped difference between a writer schema and the current one
/// for tables without `.hoodie/.schema`: some path vanished while another
/// appeared. Without column ids a by-name read can't tell a rename from a
/// drop plus an add, and would return NULLs for the renamed column.
pub fn rename_shaped(writer: &[Field], current: &[Field]) -> Option<(Vec<String>, Vec<String>)> {
    let lower = |fs: &[Field]| -> BTreeSet<String> {
        field_paths(fs)
            .into_iter()
            .map(|(p, _)| p.to_ascii_lowercase())
            .collect()
    };
    let w = lower(writer);
    let c = lower(current);
    let gone: Vec<String> = w.difference(&c).cloned().collect();
    let new: Vec<String> = c.difference(&w).cloned().collect();
    if !gone.is_empty() && !new.is_empty() {
        Some((gone, new))
    } else {
        None
    }
}

/// The schema version in effect at `instant` (a yyyyMMddHHmmssSSS string):
/// the newest version whose `version_id` is not after it.
pub fn version_at<'a>(versions: &'a [InternalVersion], instant: &str) -> Option<&'a InternalVersion> {
    let ts: i64 = instant.parse().ok()?;
    versions.iter().rev().find(|v| v.version_id <= ts)
}

/// Unsupported types anywhere in `fields`, by path.
pub fn unsupported_types(fields: &[Field]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    fn walk(prefix: &str, f: &Field, out: &mut BTreeMap<String, String>) {
        let p = if prefix.is_empty() {
            f.name.clone()
        } else {
            format!("{prefix}.{}", f.name)
        };
        if let DataType::Unsupported { name } = &f.ty {
            out.insert(p.clone(), name.clone());
        }
        for c in f.children() {
            walk(&p, c, out);
        }
    }
    for f in fields {
        walk("", f, &mut out);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internal_history_ids_and_types() {
        // Java writes the newest version first.
        let h = br#"{"schemas":[
          {"max_column_id":6,"version_id":20250102000000000,"type":"record","fields":[
            {"id":0,"name":"_hoodie_commit_time","optional":true,"type":"string"},
            {"id":5,"name":"id","optional":false,"type":"long"},
            {"id":6,"name":"full_name","optional":true,"type":"string"},
            {"id":7,"name":"amt","optional":true,"type":"decimal(10, 2)"},
            {"id":8,"name":"tags","optional":true,"type":{"type":"array","element_id":9,"element":"string","element_optional":true}},
            {"id":10,"name":"m","optional":true,"type":{"type":"map","key_id":11,"key":"string","value_id":12,"value":"timestamp","value_optional":true}}
          ]},
          {"max_column_id":6,"version_id":20250101000000000,"type":"record","fields":[
            {"id":5,"name":"id","optional":false,"type":"long"},
            {"id":6,"name":"name","optional":true,"type":"string"}
          ]}]}"#;
        let v = parse_internal_history(h).unwrap();
        assert_eq!(v.len(), 2);
        assert_eq!(v[0].version_id, 20250101000000000);
        assert_eq!(v[0].fields[1].name, "name");
        assert_eq!(v[0].fields[1].id, FieldId(7));
        let cur = &v[1].fields;
        assert_eq!(cur.len(), 5, "meta column dropped");
        assert_eq!(cur[0].id, FieldId(6));
        assert!(!cur[0].nullable);
        assert_eq!(cur[1].name, "full_name");
        assert_eq!(cur[1].id, FieldId(7));
        assert_eq!(
            cur[2].ty,
            DataType::Decimal {
                precision: 10,
                scale: 2
            }
        );
        let DataType::List { element } = &cur[3].ty else {
            panic!()
        };
        assert_eq!(element.id, FieldId(10));
        let DataType::Map { key, value } = &cur[4].ty else {
            panic!()
        };
        assert_eq!((key.id, value.id), (FieldId(12), FieldId(13)));
        assert_eq!(value.ty, DataType::TimestampTz { unit: TimeUnit::Micros });
        assert_eq!(
            version_at(&v, "20250101120000000").unwrap().version_id,
            20250101000000000
        );
        assert_eq!(
            version_at(&v, "20250103000000000").unwrap().version_id,
            20250102000000000
        );
        assert!(version_at(&v, "20241231000000000").is_none());
        // The old file binds `name` to the id the current schema calls `full_name`.
        let m = name_map(&v[0].fields);
        assert_eq!(m.entries[1].source_name, "name");
        assert_eq!(m.entries[1].field_id, FieldId(7));
    }

    #[test]
    fn avro_conversion() {
        let s = r#"{"type":"record","name":"r","namespace":"ns","fields":[
          {"name":"_hoodie_commit_time","type":["null","string"]},
          {"name":"id","type":"int"},
          {"name":"d","type":["null",{"type":"fixed","name":"fixed","size":5,"logicalType":"decimal","precision":10,"scale":5}]},
          {"name":"dt","type":[{"type":"int","logicalType":"date"},"null"]},
          {"name":"ts","type":[{"type":"long","logicalType":"timestamp-micros"},"null"]},
          {"name":"arr","type":[{"type":"array","items":[{"type":"record","name":"arr","fields":[{"name":"f1","type":["string","null"]}]},"null"]},"null"]},
          {"name":"mp","type":[{"type":"map","values":["double","null"]},"null"]},
          {"name":"again","type":["null","arr"]},
          {"name":"e","type":{"type":"enum","name":"E","symbols":["A"]}}
        ]}"#;
        let f = avro_to_fields(s).unwrap();
        let names: Vec<&str> = f.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["id", "d", "dt", "ts", "arr", "mp", "again", "e"]);
        assert!(!f[0].nullable);
        assert_eq!(f[0].ty, DataType::Int32);
        assert_eq!(
            f[1].ty,
            DataType::Decimal {
                precision: 10,
                scale: 5
            }
        );
        assert_eq!(f[2].ty, DataType::Date);
        assert_eq!(f[3].ty, DataType::TimestampTz { unit: TimeUnit::Micros });
        let DataType::List { element } = &f[4].ty else { panic!() };
        assert!(element.nullable);
        assert!(matches!(element.ty, DataType::Struct { .. }));
        assert!(matches!(f[6].ty, DataType::Struct { .. }), "named reference resolved");
        assert_eq!(f[7].ty, DataType::String);
    }

    #[test]
    fn rename_shape() {
        let a = vec![
            Field::new(1, "id", DataType::Int64, true),
            Field::new(2, "name", DataType::String, true),
        ];
        let b = vec![
            Field::new(1, "id", DataType::Int64, true),
            Field::new(3, "full", DataType::String, true),
        ];
        let c = vec![
            Field::new(1, "id", DataType::Int64, true),
            Field::new(2, "NAME", DataType::String, true),
            Field::new(3, "x", DataType::String, true),
        ];
        assert!(rename_shaped(&a, &b).is_some());
        assert!(rename_shaped(&a, &c).is_none(), "case-only and pure adds are fine");
    }
}
