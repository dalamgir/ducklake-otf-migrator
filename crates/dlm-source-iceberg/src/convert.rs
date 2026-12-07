//! Conversions from iceberg-rust spec types to the neutral model: schemas,
//! partition specs, typed values (bounds, partition tuples, defaults) and the
//! `schema.name-mapping.default` name map.

use dlm_model::schema::{DataType, Field, FieldId, FieldIdSource, Schema, SchemaId, TimeUnit};
use dlm_model::table::{NameMap, NameMapEntry, PartitionField, PartitionSpec, SpecId, Transform};
use dlm_model::value::Value;
use dlm_model::{DlmError, Result};
use iceberg::spec::{
    Datum, Literal, MappedField, NameMapping, NestedField, PrimitiveLiteral, PrimitiveType, Struct, StructType,
    Transform as IcebergTransform, Type,
};

/// One Iceberg schema as a neutral schema with native field ids.
pub fn schema(s: &iceberg::spec::Schema) -> Schema {
    Schema {
        id: SchemaId(s.schema_id() as i64),
        fields: s.as_struct().fields().iter().map(|f| field(f)).collect(),
        id_source: FieldIdSource::Native,
    }
}

pub fn field(f: &NestedField) -> Field {
    let ty = data_type(&f.field_type);
    let prim = f.field_type.as_primitive_type();
    let default = |l: &Option<Literal>| match (l, prim) {
        (Some(Literal::Primitive(p)), Some(pt)) => Some(primitive_value(p, pt)),
        _ => None,
    };
    Field {
        id: FieldId(f.id as i64),
        name: f.name.clone(),
        physical_name: None,
        initial_default: default(&f.initial_default),
        write_default: default(&f.write_default),
        ty,
        nullable: !f.required,
        doc: f.doc.clone(),
    }
}

pub fn data_type(t: &Type) -> DataType {
    match t {
        Type::Primitive(p) => primitive_type(p),
        Type::Struct(s) => DataType::Struct {
            fields: s.fields().iter().map(|f| field(f)).collect(),
        },
        Type::List(l) => DataType::List {
            element: Box::new(field(&l.element_field)),
        },
        Type::Map(m) => DataType::Map {
            key: Box::new(field(&m.key_field)),
            value: Box::new(field(&m.value_field)),
        },
        Type::Variant(_) => DataType::Variant,
    }
}

pub fn primitive_type(p: &PrimitiveType) -> DataType {
    match p {
        PrimitiveType::Boolean => DataType::Boolean,
        PrimitiveType::Int => DataType::Int32,
        PrimitiveType::Long => DataType::Int64,
        PrimitiveType::Float => DataType::Float32,
        PrimitiveType::Double => DataType::Float64,
        PrimitiveType::Decimal { precision, scale } => DataType::Decimal {
            precision: *precision as u8,
            scale: *scale as u8,
        },
        PrimitiveType::Date => DataType::Date,
        PrimitiveType::Time => DataType::Time,
        PrimitiveType::Timestamp => DataType::Timestamp { unit: TimeUnit::Micros },
        PrimitiveType::Timestamptz => DataType::TimestampTz { unit: TimeUnit::Micros },
        PrimitiveType::TimestampNs => DataType::Timestamp { unit: TimeUnit::Nanos },
        PrimitiveType::TimestamptzNs => DataType::TimestampTz { unit: TimeUnit::Nanos },
        PrimitiveType::String => DataType::String,
        PrimitiveType::Uuid => DataType::Uuid,
        PrimitiveType::Fixed(n) => DataType::FixedBinary { length: *n as u32 },
        PrimitiveType::Binary => DataType::Binary,
    }
}

/// A primitive literal interpreted per its Iceberg type. The physical forms
/// follow the spec's in-memory representation (spec/values/literal.rs):
/// dates as days, times and timestamps as micros (nanos for `_ns`), decimals
/// unscaled i128, uuids u128 big-endian.
pub fn primitive_value(l: &PrimitiveLiteral, t: &PrimitiveType) -> Value {
    use PrimitiveLiteral as L;
    match (t, l) {
        (_, L::AboveMax) | (_, L::BelowMin) => Value::Null,
        (PrimitiveType::Boolean, L::Boolean(b)) => Value::Boolean(*b),
        (PrimitiveType::Int | PrimitiveType::Long, L::Int(v)) => Value::Int(*v as i64),
        (PrimitiveType::Int | PrimitiveType::Long, L::Long(v)) => Value::Int(*v),
        (PrimitiveType::Float, L::Float(v)) => Value::Float32(v.0),
        (PrimitiveType::Double, L::Float(v)) => Value::Float64(v.0 as f64),
        (PrimitiveType::Double, L::Double(v)) => Value::Float64(v.0),
        (PrimitiveType::Decimal { .. }, L::Int128(v)) => Value::Decimal(*v),
        (PrimitiveType::Decimal { .. }, L::Int(v)) => Value::Decimal(*v as i128),
        (PrimitiveType::Decimal { .. }, L::Long(v)) => Value::Decimal(*v as i128),
        (PrimitiveType::Date, L::Int(v)) => Value::Date(*v),
        (PrimitiveType::Time, L::Long(v)) => Value::Time(*v),
        (PrimitiveType::Timestamp, L::Long(v)) => Value::Timestamp(*v),
        (PrimitiveType::Timestamptz, L::Long(v)) => Value::TimestampTz(*v),
        (PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs, L::Long(v)) => Value::TimestampNanos(*v),
        (PrimitiveType::String, L::String(s)) => Value::String(s.clone()),
        (PrimitiveType::Uuid, L::UInt128(v)) => Value::Uuid(v.to_be_bytes()),
        (PrimitiveType::Uuid, L::Binary(b)) if b.len() == 16 => {
            let mut a = [0u8; 16];
            a.copy_from_slice(b);
            Value::Uuid(a)
        }
        (PrimitiveType::Fixed(_) | PrimitiveType::Binary, L::Binary(b)) => Value::Binary(b.clone()),
        // A literal that doesn't match its declared type: keep it untyped
        // rather than guessing a conversion.
        (_, other) => untyped(other),
    }
}

fn untyped(l: &PrimitiveLiteral) -> Value {
    use PrimitiveLiteral as L;
    match l {
        L::Boolean(b) => Value::Boolean(*b),
        L::Int(v) => Value::Int(*v as i64),
        L::Long(v) => Value::Int(*v),
        L::Float(v) => Value::Float32(v.0),
        L::Double(v) => Value::Float64(v.0),
        L::String(s) => Value::String(s.clone()),
        L::Binary(b) => Value::Binary(b.clone()),
        L::Int128(v) => Value::Decimal(*v),
        L::UInt128(v) => Value::Uuid(v.to_be_bytes()),
        L::AboveMax | L::BelowMin => Value::Null,
    }
}

/// A manifest bound (already decoded from Iceberg's single-value binary
/// serialization by `Datum::try_from_bytes`).
pub fn datum(d: &Datum) -> Value {
    primitive_value(d.literal(), d.data_type())
}

/// The typed partition tuple of a data file, in spec field order.
/// `partition_type` is the spec's result struct (`PartitionSpec::partition_type`).
pub fn partition_tuple(p: &Struct, partition_type: &StructType) -> Vec<Value> {
    p.iter()
        .enumerate()
        .map(|(i, lit)| match lit {
            None => Value::Null,
            Some(Literal::Primitive(pl)) => match partition_type
                .fields()
                .get(i)
                .and_then(|f| f.field_type.as_primitive_type())
            {
                Some(pt) => primitive_value(pl, pt),
                None => untyped(pl),
            },
            // Partition values are always primitive.
            Some(_) => Value::Null,
        })
        .collect()
}

pub fn transform(t: &IcebergTransform) -> Transform {
    match t {
        IcebergTransform::Identity => Transform::Identity,
        IcebergTransform::Year => Transform::Year,
        IcebergTransform::Month => Transform::Month,
        IcebergTransform::Day => Transform::Day,
        IcebergTransform::Hour => Transform::Hour,
        IcebergTransform::Bucket(n) => Transform::Bucket(*n),
        IcebergTransform::Truncate(n) => Transform::Truncate(*n),
        IcebergTransform::Void => Transform::Void,
        IcebergTransform::Unknown => Transform::Unknown("unknown".into()),
    }
}

pub fn partition_spec(s: &iceberg::spec::PartitionSpec) -> PartitionSpec {
    PartitionSpec {
        id: SpecId(s.spec_id() as i64),
        fields: s
            .fields()
            .iter()
            .map(|f| PartitionField {
                source_field: FieldId(f.source_id as i64),
                partition_field_id: f.field_id as i64,
                name: f.name.clone(),
                transform: transform(&f.transform),
            })
            .collect(),
    }
}

/// `schema.name-mapping.default` as a neutral name map. Each alias in
/// `names` becomes its own entry with the same field id; entries without a
/// field id are dropped (Iceberg treats them as unmapped: spec "Column
/// Projection", spec/name_mapping/mod.rs).
pub fn name_map(json: &str) -> Result<NameMap> {
    let m: NameMapping = json
        .parse()
        .map_err(|e| DlmError::InvalidSource(format!("schema.name-mapping.default: {e}")))?;
    fn entries(fields: &[&MappedField]) -> Vec<NameMapEntry> {
        let mut out = Vec::new();
        for f in fields {
            let Some(id) = f.field_id() else { continue };
            let children: Vec<&MappedField> = f.fields().iter().map(|c| c.as_ref()).collect();
            let children = entries(&children);
            for n in f.names() {
                out.push(NameMapEntry {
                    source_name: n.clone(),
                    field_id: FieldId(id as i64),
                    is_partition: false,
                    children: children.clone(),
                });
            }
        }
        out
    }
    let top: Vec<&MappedField> = m.fields().iter().collect();
    Ok(NameMap { entries: entries(&top) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{ListType, MapType};
    use std::sync::Arc;

    #[test]
    fn decodes_bounds_per_single_value_serialization() {
        let cases: Vec<(Vec<u8>, PrimitiveType, Value)> = vec![
            (vec![1], PrimitiveType::Boolean, Value::Boolean(true)),
            (7i32.to_le_bytes().to_vec(), PrimitiveType::Int, Value::Int(7)),
            ((-3i64).to_le_bytes().to_vec(), PrimitiveType::Long, Value::Int(-3)),
            (1.5f32.to_le_bytes().to_vec(), PrimitiveType::Float, Value::Float32(1.5)),
            (
                2.25f64.to_le_bytes().to_vec(),
                PrimitiveType::Double,
                Value::Float64(2.25),
            ),
            (19000i32.to_le_bytes().to_vec(), PrimitiveType::Date, Value::Date(19000)),
            (5i64.to_le_bytes().to_vec(), PrimitiveType::Time, Value::Time(5)),
            (
                1_700_000_000_000_000i64.to_le_bytes().to_vec(),
                PrimitiveType::Timestamptz,
                Value::TimestampTz(1_700_000_000_000_000),
            ),
            (
                9i64.to_le_bytes().to_vec(),
                PrimitiveType::TimestampNs,
                Value::TimestampNanos(9),
            ),
            (b"abc".to_vec(), PrimitiveType::String, Value::String("abc".into())),
            // decimal: minimal big-endian two's complement of the unscaled value
            (
                vec![0x30, 0x39],
                PrimitiveType::Decimal { precision: 9, scale: 2 },
                Value::Decimal(12345),
            ),
            (
                vec![0xff],
                PrimitiveType::Decimal { precision: 9, scale: 2 },
                Value::Decimal(-1),
            ),
            (
                (0u8..16).collect(),
                PrimitiveType::Uuid,
                Value::Uuid(std::array::from_fn(|i| i as u8)),
            ),
            (vec![1, 2, 3], PrimitiveType::Fixed(3), Value::Binary(vec![1, 2, 3])),
            (vec![9], PrimitiveType::Binary, Value::Binary(vec![9])),
        ];
        for (bytes, ty, want) in cases {
            let d = Datum::try_from_bytes(&bytes, ty.clone()).unwrap();
            assert_eq!(datum(&d), want, "{ty:?}");
        }
        // int widened to long: an old int bound read under a long column
        assert_eq!(
            primitive_value(&PrimitiveLiteral::Int(4), &PrimitiveType::Long),
            Value::Int(4)
        );
    }

    #[test]
    fn converts_nested_types_with_ids_and_defaults() {
        let f = NestedField::optional(
            3,
            "m",
            Type::Map(MapType {
                key_field: Arc::new(NestedField::map_key_element(4, Type::Primitive(PrimitiveType::String))),
                value_field: Arc::new(NestedField::map_value_element(
                    5,
                    Type::List(ListType {
                        element_field: Arc::new(NestedField::list_element(
                            6,
                            Type::Primitive(PrimitiveType::Decimal {
                                precision: 10,
                                scale: 2,
                            }),
                            false,
                        )),
                    }),
                    false,
                )),
            }),
        );
        let g = field(&f);
        assert_eq!(g.id, FieldId(3));
        let DataType::Map { key, value } = &g.ty else { panic!() };
        assert_eq!((key.id, key.name.as_str(), key.nullable), (FieldId(4), "key", false));
        assert_eq!(value.id, FieldId(5));
        let DataType::List { element } = &value.ty else {
            panic!()
        };
        assert_eq!(element.id, FieldId(6));
        assert_eq!(
            element.ty,
            DataType::Decimal {
                precision: 10,
                scale: 2
            }
        );

        let d = NestedField::optional(7, "d", Type::Primitive(PrimitiveType::Int))
            .with_initial_default(Literal::int(42))
            .with_write_default(Literal::int(43));
        let d = field(&d);
        assert_eq!(d.initial_default, Some(Value::Int(42)));
        assert_eq!(d.write_default, Some(Value::Int(43)));
    }

    #[test]
    fn name_map_keeps_aliases_and_nesting() {
        let json = r#"[
            {"field-id": 1, "names": ["id", "record_id"]},
            {"names": ["unmapped"]},
            {"field-id": 2, "names": ["loc"], "fields": [
                {"field-id": 3, "names": ["lat"]},
                {"field-id": 4, "names": ["long"]}
            ]}
        ]"#;
        let m = name_map(json).unwrap();
        let names: Vec<_> = m
            .entries
            .iter()
            .map(|e| (e.source_name.as_str(), e.field_id.0))
            .collect();
        assert_eq!(names, vec![("id", 1), ("record_id", 1), ("loc", 2)]);
        assert_eq!(m.entries[2].children.len(), 2);
        assert_eq!(m.entries[2].children[1].source_name, "long");
    }
}
