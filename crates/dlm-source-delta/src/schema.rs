//! Delta `metaData.schemaString` (Spark JSON schema) to the neutral schema.
//!
//! We parse the schema string ourselves instead of walking kernel's
//! `StructType`: the JSON carries every field-metadata key we need
//! (`delta.columnMapping.*`, `delta.generationExpression`, `delta.identity.*`,
//! `CURRENT_DEFAULT`, nested ids) in one place, and the same code serves both
//! the latest snapshot and historical `metaData` actions read from commits.

use dlm_model::schema::{DataType, Field, FieldId, FieldIdSource, TimeUnit, allocate_field_ids};
use dlm_model::table::{Blocker, BlockerKind, BlockerScope, NameMap, NameMapEntry};
use dlm_model::{DlmError, Result};
use serde_json::Value as Json;
use std::collections::BTreeMap;

/// Delta column mapping mode (`delta.columnMapping.mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmMode {
    None,
    Id,
    Name,
}

impl CmMode {
    pub fn from_config(config: &BTreeMap<String, String>) -> Self {
        match config.get("delta.columnMapping.mode").map(|s| s.to_ascii_lowercase()) {
            Some(m) if m == "id" => CmMode::Id,
            Some(m) if m == "name" => CmMode::Name,
            _ => CmMode::None,
        }
    }
}

/// Synthetic ids for list elements and map keys/values that have no
/// `delta.columnMapping.nested.ids` entry start here. Delta column-mapping ids
/// are i32 Parquet field ids, so anything above `i32::MAX` can never collide
/// with an id a later schema version assigns (`delta.columnMapping.maxColumnId`
/// keeps growing), and never appears in a Parquet footer.
pub const SYNTHETIC_ID_BASE: i64 = 1 << 31;

/// A converted Delta schema.
#[derive(Debug, Clone)]
pub struct DeltaSchema {
    pub fields: Vec<Field>,
    pub id_source: FieldIdSource,
    /// Field ids of list elements / map keys and values that got synthetic ids
    /// (no native Parquet field id exists for them).
    pub synthetic_nested: bool,
    pub blockers: Vec<Blocker>,
}

/// Convert `schema_string` under `mode`.
///
/// `known` carries path → id assignments across schema versions (oldest
/// first): for tables without column mapping it is the allocator's map; with
/// column mapping it only holds synthetic nested ids.
pub fn convert_schema(schema_string: &str, mode: CmMode, known: &mut BTreeMap<String, FieldId>) -> Result<DeltaSchema> {
    let root: Json = serde_json::from_str(schema_string)
        .map_err(|e| DlmError::InvalidSource(format!("Delta schemaString is not JSON: {e}")))?;
    let fields_json = root
        .get("fields")
        .and_then(Json::as_array)
        .ok_or_else(|| DlmError::InvalidSource("Delta schemaString has no fields".into()))?;
    let mut cx = Cx {
        mode,
        blockers: vec![],
        synthetic: vec![],
    };
    let mut fields = Vec::with_capacity(fields_json.len());
    for f in fields_json {
        fields.push(cx.struct_field(f, "")?);
    }
    let synthetic_nested = !cx.synthetic.is_empty();
    let id_source = match mode {
        CmMode::None => {
            allocate_field_ids(&mut fields, known);
            FieldIdSource::Allocated
        }
        CmMode::Id | CmMode::Name => {
            // Give synthetic nested fields stable ids keyed by their physical path.
            let mut next = known
                .values()
                .map(|f| f.0)
                .filter(|v| *v >= SYNTHETIC_ID_BASE)
                .max()
                .map(|m| m + 1)
                .unwrap_or(SYNTHETIC_ID_BASE);
            assign_synthetic(&mut fields, "", known, &mut next);
            FieldIdSource::Native
        }
    };
    // Re-scope column blockers now that ids are final.
    let mut blockers = cx.blockers;
    resolve_blocker_columns(&mut blockers, &fields);
    Ok(DeltaSchema {
        fields,
        id_source,
        synthetic_nested,
        blockers,
    })
}

/// Column blockers are recorded with the field's logical path in `detail`
/// (prefix `path:<p>|`) before ids are known; swap in the id.
fn resolve_blocker_columns(blockers: &mut [Blocker], fields: &[Field]) {
    fn find(fields: &[&Field], path: &[&str]) -> Option<FieldId> {
        let (head, rest) = path.split_first()?;
        let f = fields.iter().find(|f| f.name == *head)?;
        if rest.is_empty() {
            Some(f.id)
        } else {
            find(&f.children(), rest)
        }
    }
    let top: Vec<&Field> = fields.iter().collect();
    for b in blockers.iter_mut() {
        if let Some((path, detail)) = b.detail.strip_prefix("path:").and_then(|r| r.split_once('|')) {
            let parts: Vec<&str> = path.split('.').collect();
            if let Some(id) = find(&top, &parts) {
                b.scope = BlockerScope::Column(id);
            }
            b.detail = format!("column {path}: {detail}");
        }
    }
}

fn assign_synthetic(fields: &mut [Field], prefix: &str, known: &mut BTreeMap<String, FieldId>, next: &mut i64) {
    for f in fields {
        let path = if prefix.is_empty() {
            f.physical().to_string()
        } else {
            format!("{prefix}.{}", f.physical())
        };
        if f.id.0 < 0 {
            let id = *known.entry(format!("synthetic:{path}")).or_insert_with(|| {
                let id = FieldId(*next);
                *next += 1;
                id
            });
            f.id = id;
        }
        match &mut f.ty {
            DataType::Struct { fields } => assign_synthetic(fields, &path, known, next),
            DataType::List { element } => assign_synthetic(std::slice::from_mut(element.as_mut()), &path, known, next),
            DataType::Map { key, value } => {
                assign_synthetic(std::slice::from_mut(key.as_mut()), &path, known, next);
                assign_synthetic(std::slice::from_mut(value.as_mut()), &path, known, next);
            }
            _ => {}
        }
    }
}

struct Cx {
    mode: CmMode,
    blockers: Vec<Blocker>,
    synthetic: Vec<String>,
}

fn meta_i64(meta: Option<&Json>, key: &str) -> Option<i64> {
    meta?
        .get(key)
        .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
}

fn meta_str<'a>(meta: Option<&'a Json>, key: &str) -> Option<&'a str> {
    meta?.get(key).and_then(Json::as_str)
}

impl Cx {
    fn column_blocker(&mut self, kind: BlockerKind, path: &str, detail: impl Into<String>) {
        self.blockers.push(Blocker {
            kind,
            scope: BlockerScope::Table,
            detail: format!("path:{path}|{}", detail.into()),
        });
    }

    /// A top-level or struct-member field.
    fn struct_field(&mut self, f: &Json, parent_path: &str) -> Result<Field> {
        let name = f
            .get("name")
            .and_then(Json::as_str)
            .ok_or_else(|| DlmError::InvalidSource("Delta schema field without a name".into()))?
            .to_string();
        let path = if parent_path.is_empty() {
            name.clone()
        } else {
            format!("{parent_path}.{name}")
        };
        let nullable = f.get("nullable").and_then(Json::as_bool).unwrap_or(true);
        let meta = f.get("metadata");
        let (id, physical) = match self.mode {
            CmMode::None => (0, None),
            CmMode::Id | CmMode::Name => {
                let id = meta_i64(meta, "delta.columnMapping.id").ok_or_else(|| {
                    DlmError::InvalidSource(format!(
                        "column mapping is on but field '{path}' has no delta.columnMapping.id"
                    ))
                })?;
                let phys = meta_str(meta, "delta.columnMapping.physicalName")
                    .map(str::to_string)
                    .filter(|p| p != &name);
                (id, phys)
            }
        };
        if meta_str(meta, "delta.generationExpression").is_some() {
            self.column_blocker(
                BlockerKind::LostFeature,
                &path,
                "generated column (delta.generationExpression); DuckLake stores the values but not the expression",
            );
        }
        if meta.and_then(|m| m.get("delta.identity.start")).is_some()
            || meta.and_then(|m| m.get("delta.identity.allowExplicitInsert")).is_some()
        {
            self.column_blocker(
                BlockerKind::LostFeature,
                &path,
                "identity column (delta.identity.*); the sequence is not carried over",
            );
        }
        if meta_str(meta, "delta.invariants").is_some() {
            self.column_blocker(BlockerKind::LostFeature, &path, "column invariant (delta.invariants)");
        }
        if meta_str(meta, "CURRENT_DEFAULT").is_some() {
            self.column_blocker(
                BlockerKind::LostFeature,
                &path,
                "column default (CURRENT_DEFAULT) is a SQL expression and is not carried over",
            );
        }
        let nested_ids = meta
            .and_then(|m| {
                m.get("delta.columnMapping.nested.ids")
                    .or_else(|| m.get("parquet.field.nested.ids"))
            })
            .cloned();
        let phys_name = physical.clone().unwrap_or_else(|| name.clone());
        let ty_json = f
            .get("type")
            .ok_or_else(|| DlmError::InvalidSource(format!("Delta schema field '{path}' has no type")))?;
        let ty = self.data_type(ty_json, &path, &phys_name, &name, nested_ids.as_ref())?;
        Ok(Field {
            id: FieldId(id),
            name,
            physical_name: physical,
            ty,
            nullable,
            initial_default: None,
            write_default: None,
            doc: meta_str(meta, "comment").map(str::to_string),
        })
    }

    /// A list element / map key or value: no StructField of its own, so its id
    /// comes from the nearest field's nested-ids map (keyed by
    /// `<physical path>.element` etc.) or is synthetic.
    #[allow(clippy::too_many_arguments)]
    fn synthetic_field(
        &mut self,
        name: &str,
        ty_json: &Json,
        nullable: bool,
        path: &str,
        id_key_phys: &str,
        id_key_logical: &str,
        nested_ids: Option<&Json>,
    ) -> Result<Field> {
        let key_p = format!("{id_key_phys}.{name}");
        let key_l = format!("{id_key_logical}.{name}");
        let id = match self.mode {
            CmMode::None => 0,
            _ => match nested_ids
                .and_then(|n| n.get(&key_p).or_else(|| n.get(&key_l)))
                .and_then(Json::as_i64)
            {
                Some(id) => id,
                None => {
                    self.synthetic.push(key_p.clone());
                    -1
                }
            },
        };
        let child_path = format!("{path}.{name}");
        let ty = self.data_type(ty_json, &child_path, &key_p, &key_l, nested_ids)?;
        Ok(Field {
            id: FieldId(id),
            name: name.to_string(),
            physical_name: None,
            ty,
            nullable,
            initial_default: None,
            write_default: None,
            doc: None,
        })
    }

    fn data_type(
        &mut self,
        t: &Json,
        path: &str,
        id_key_phys: &str,
        id_key_logical: &str,
        nested_ids: Option<&Json>,
    ) -> Result<DataType> {
        if let Some(s) = t.as_str() {
            return Ok(self.primitive(s, path));
        }
        let kind = t.get("type").and_then(Json::as_str).unwrap_or("");
        match kind {
            "struct" => {
                let mut fields = vec![];
                for f in t.get("fields").and_then(Json::as_array).into_iter().flatten() {
                    fields.push(self.struct_field(f, path)?);
                }
                Ok(DataType::Struct { fields })
            }
            "array" => {
                let el = t
                    .get("elementType")
                    .ok_or_else(|| DlmError::InvalidSource(format!("array '{path}' without elementType")))?;
                let nullable = t.get("containsNull").and_then(Json::as_bool).unwrap_or(true);
                let element =
                    self.synthetic_field("element", el, nullable, path, id_key_phys, id_key_logical, nested_ids)?;
                Ok(DataType::List {
                    element: Box::new(element),
                })
            }
            "map" => {
                let k = t
                    .get("keyType")
                    .ok_or_else(|| DlmError::InvalidSource(format!("map '{path}' without keyType")))?;
                let v = t
                    .get("valueType")
                    .ok_or_else(|| DlmError::InvalidSource(format!("map '{path}' without valueType")))?;
                let vn = t.get("valueContainsNull").and_then(Json::as_bool).unwrap_or(true);
                let key = self.synthetic_field("key", k, false, path, id_key_phys, id_key_logical, nested_ids)?;
                let value = self.synthetic_field("value", v, vn, path, id_key_phys, id_key_logical, nested_ids)?;
                Ok(DataType::Map {
                    key: Box::new(key),
                    value: Box::new(value),
                })
            }
            other => {
                self.column_blocker(BlockerKind::UnsupportedType, path, format!("unknown Delta type {t}"));
                Ok(DataType::Unsupported {
                    name: if other.is_empty() {
                        t.to_string()
                    } else {
                        other.to_string()
                    },
                })
            }
        }
    }

    fn primitive(&mut self, s: &str, path: &str) -> DataType {
        let lower = s.trim().to_ascii_lowercase();
        match lower.as_str() {
            "string" => DataType::String,
            "long" | "bigint" => DataType::Int64,
            "integer" | "int" => DataType::Int32,
            "short" | "smallint" => DataType::Int16,
            "byte" | "tinyint" => DataType::Int8,
            "float" | "real" => DataType::Float32,
            "double" => DataType::Float64,
            "boolean" => DataType::Boolean,
            "binary" => DataType::Binary,
            "date" => DataType::Date,
            // Delta `timestamp` is an instant (UTC-adjusted); `timestamp_ntz` is
            // wall-clock (delta2ducklake docs/IMPLEMENTATION.md delta/schema.py).
            "timestamp" => DataType::TimestampTz { unit: TimeUnit::Micros },
            "timestamp_ntz" => DataType::Timestamp { unit: TimeUnit::Micros },
            "void" => {
                self.column_blocker(
                    BlockerKind::UnsupportedType,
                    path,
                    "void column: always NULL and never written to data files; DuckLake has no NULL type",
                );
                DataType::Unsupported { name: "void".into() }
            }
            "variant" => {
                self.column_blocker(
                    BlockerKind::UnsupportedType,
                    path,
                    "Delta variant column (struct<value,metadata> without a guaranteed Parquet VARIANT \
                     annotation); route to rewrite unless the footer shows a native VARIANT",
                );
                DataType::Variant
            }
            _ if lower.starts_with("decimal") => match parse_decimal_type(&lower) {
                Some((p, sc)) => DataType::Decimal {
                    precision: p,
                    scale: sc,
                },
                None => {
                    self.column_blocker(BlockerKind::UnsupportedType, path, format!("bad decimal type '{s}'"));
                    DataType::Unsupported { name: s.to_string() }
                }
            },
            _ if lower.starts_with("interval") => {
                self.column_blocker(
                    BlockerKind::UnsupportedType,
                    path,
                    format!("Delta {s} has no DuckLake equivalent with the same physical encoding"),
                );
                DataType::Interval
            }
            _ if lower.starts_with("geometry") || lower.starts_with("geography") => {
                self.column_blocker(BlockerKind::UnsupportedType, path, format!("Delta {s} column"));
                DataType::Geometry
            }
            _ => {
                self.column_blocker(BlockerKind::UnsupportedType, path, format!("unknown Delta type '{s}'"));
                DataType::Unsupported { name: s.to_string() }
            }
        }
    }
}

fn parse_decimal_type(s: &str) -> Option<(u8, u8)> {
    if s == "decimal" {
        return Some((10, 0));
    }
    let inner = s.strip_prefix("decimal")?.trim().strip_prefix('(')?.strip_suffix(')')?;
    let (p, sc) = inner.split_once(',')?;
    Some((p.trim().parse().ok()?, sc.trim().parse().ok()?))
}

/// The name map for files of this schema: physical names (logical names
/// without column mapping) to field ids, nested; list children are named
/// `element`, map children `key`/`value` (the shape DuckLake's add-files
/// MapColumn builds, ducklake_add_data_files.cpp). `partition_keys` are the
/// top-level fields read from `k=v` path segments (`is_partition`).
pub fn name_map(fields: &[Field], partition_keys: &[(FieldId, String)]) -> NameMap {
    fn entry(f: &Field) -> NameMapEntry {
        let children = match &f.ty {
            DataType::Struct { fields } => fields.iter().map(entry).collect(),
            DataType::List { element } => vec![entry(element)],
            DataType::Map { key, value } => vec![entry(key), entry(value)],
            _ => vec![],
        };
        NameMapEntry {
            source_name: f.physical().to_string(),
            field_id: f.id,
            is_partition: false,
            children,
        }
    }
    let mut entries = vec![];
    for f in fields {
        if let Some((_, key)) = partition_keys.iter().find(|(id, _)| *id == f.id) {
            entries.push(NameMapEntry {
                source_name: key.clone(),
                field_id: f.id,
                is_partition: true,
                children: vec![],
            });
        } else {
            entries.push(entry(f));
        }
    }
    NameMap { entries }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_types() {
        assert_eq!(parse_decimal_type("decimal(10,2)"), Some((10, 2)));
        assert_eq!(parse_decimal_type("decimal(38, 18)"), Some((38, 18)));
        assert_eq!(parse_decimal_type("decimal"), Some((10, 0)));
    }

    #[test]
    fn column_mapping_ids_and_synthetic_nested() {
        let s = r#"{"type":"struct","fields":[
          {"name":"a","type":"long","nullable":true,"metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-a"}},
          {"name":"l","type":{"type":"array","elementType":"integer","containsNull":true},"nullable":true,
           "metadata":{"delta.columnMapping.id":2,"delta.columnMapping.physicalName":"col-l"}},
          {"name":"m","type":{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":true},"nullable":true,
           "metadata":{"delta.columnMapping.id":3,"delta.columnMapping.physicalName":"col-m",
                       "delta.columnMapping.nested.ids":{"col-m.key":10,"col-m.value":11}}}
        ]}"#;
        let mut known = BTreeMap::new();
        let d = convert_schema(s, CmMode::Name, &mut known).unwrap();
        assert_eq!(d.fields[0].id, FieldId(1));
        assert_eq!(d.fields[0].physical(), "col-a");
        let DataType::List { element } = &d.fields[1].ty else {
            panic!()
        };
        assert_eq!(element.id, FieldId(SYNTHETIC_ID_BASE));
        let DataType::Map { key, value } = &d.fields[2].ty else {
            panic!()
        };
        assert_eq!((key.id, value.id), (FieldId(10), FieldId(11)));
        assert!(d.synthetic_nested);
        // Stable across a re-conversion with the same known map.
        let d2 = convert_schema(s, CmMode::Name, &mut known).unwrap();
        let DataType::List { element: e2 } = &d2.fields[1].ty else {
            panic!()
        };
        assert_eq!(e2.id, element.id);
    }

    #[test]
    fn feature_blockers() {
        let s = r#"{"type":"struct","fields":[
          {"name":"g","type":"long","nullable":true,"metadata":{"delta.generationExpression":"a + 1"}},
          {"name":"i","type":"interval day to second","nullable":true,"metadata":{}},
          {"name":"v","type":"void","nullable":true,"metadata":{}}
        ]}"#;
        let mut known = BTreeMap::new();
        let d = convert_schema(s, CmMode::None, &mut known).unwrap();
        assert_eq!(d.fields[0].id, FieldId(1));
        assert_eq!(d.blockers.len(), 3);
        assert_eq!(d.blockers[0].kind, BlockerKind::LostFeature);
        assert_eq!(d.blockers[0].scope, BlockerScope::Column(FieldId(1)));
        assert_eq!(d.blockers[1].kind, BlockerKind::UnsupportedType);
        assert_eq!(d.fields[1].ty, DataType::Interval);
    }
}
