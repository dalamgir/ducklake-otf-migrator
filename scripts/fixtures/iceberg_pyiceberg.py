#!/usr/bin/env python3
"""Generate Iceberg fixture tables with pyiceberg, plus what pyiceberg reports
about them, for dlm-source-iceberg's tests.

Usage: iceberg_pyiceberg.py <out_dir>

Writes <out_dir>/warehouse/... (tables, via a SQLite catalog) and
<out_dir>/expect.json: per table its location, metadata location, schemas,
specs, refs, name mapping, the live data files of the current snapshot (with
partition values and decoded bounds rendered in dlm_model::value::Value's JSON
shape) and, per main-lineage snapshot, the set of live data files that a
pyiceberg scan sees (to check history replay independently).

Metadata holds absolute paths, so tables are generated at test time into a
temp dir rather than committed. Needs pyiceberg[sql-sqlite,pyarrow] (tested
with pyiceberg 0.12, pyarrow 26).
"""

import datetime as dt
import decimal
import json
import os
import shutil
import sys
import uuid

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg import conversions
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import BucketTransform, DayTransform, IdentityTransform, TruncateTransform
from pyiceberg.types import (
    BinaryType,
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FixedType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    MapType,
    NestedField,
    StringType,
    StructType,
    TimestampNanoType,
    TimestamptzNanoType,
    TimestampType,
    TimestamptzType,
    TimeType,
    UUIDType,
)

UTC = dt.timezone.utc


def value_json(t, v):
    """A python value of iceberg primitive type t as dlm_model Value JSON."""
    if v is None:
        return {"t": "null"}
    if isinstance(t, BooleanType):
        return {"t": "boolean", "v": bool(v)}
    if isinstance(t, (IntegerType, LongType)):
        return {"t": "int", "v": int(v)}
    if isinstance(t, FloatType):
        return {"t": "float32", "v": float(v)}
    if isinstance(t, DoubleType):
        return {"t": "float64", "v": float(v)}
    if isinstance(t, DecimalType):
        if isinstance(v, decimal.Decimal):
            v = int(v.scaleb(t.scale).to_integral_value())
        return {"t": "decimal", "v": int(v)}
    if isinstance(t, DateType):
        if isinstance(v, dt.date):
            v = (v - dt.date(1970, 1, 1)).days
        return {"t": "date", "v": int(v)}
    if isinstance(t, TimeType):
        return {"t": "time", "v": int(v)}
    if isinstance(t, (TimestampNanoType, TimestamptzNanoType)):
        return {"t": "timestamp_nanos", "v": int(v)}
    if isinstance(t, TimestamptzType):
        return {"t": "timestamp_tz", "v": int(v)}
    if isinstance(t, TimestampType):
        return {"t": "timestamp", "v": int(v)}
    if isinstance(t, StringType):
        return {"t": "string", "v": str(v)}
    if isinstance(t, UUIDType):
        b = v.bytes if isinstance(v, uuid.UUID) else bytes(v)
        return {"t": "uuid", "v": list(b)}
    if isinstance(t, (FixedType, BinaryType)):
        return {"t": "binary", "v": list(bytes(v))}
    raise TypeError(f"unhandled type {t}")


def field_type_by_id(schema, fid):
    try:
        return schema.find_type(fid)
    except ValueError:
        return None


def describe(tbl, name):
    meta = tbl.metadata
    io = tbl.io
    cur = tbl.current_snapshot()
    out = {
        "name": name,
        "location": meta.location,
        "metadata_location": tbl.metadata_location,
        "format_version": meta.format_version,
        "table_uuid": str(meta.table_uuid),
        "current_schema_id": meta.current_schema_id,
        "default_spec_id": meta.default_spec_id,
        "current_snapshot_id": cur.snapshot_id if cur else None,
        "schemas": [json.loads(s.model_dump_json(by_alias=True)) for s in meta.schemas],
        "specs": [json.loads(s.model_dump_json(by_alias=True)) for s in meta.partition_specs],
        "refs": {k: json.loads(v.model_dump_json(by_alias=True)) for k, v in meta.refs.items()},
        "properties": dict(meta.properties),
        "name_mapping": json.loads(tbl.name_mapping().model_dump_json(by_alias=True))
        if tbl.name_mapping()
        else None,
        "files": [],
        "snapshots": [],
    }
    schemas = {s.schema_id: s for s in meta.schemas}
    specs = {s.spec_id: s for s in meta.partition_specs}
    if cur is None:
        return out
    for task in tbl.scan().plan_files():
        df = task.file
        spec = specs[df.spec_id]
        ptype = spec.partition_type(meta.schema())
        part = [value_json(f.field_type, df.partition[i]) for i, f in enumerate(ptype.fields)]
        stats = {}
        for fid in sorted(set(df.lower_bounds or {}) | set(df.value_counts or {})):
            t = field_type_by_id(meta.schema(), fid)
            lo = (df.lower_bounds or {}).get(fid)
            hi = (df.upper_bounds or {}).get(fid)
            stats[str(fid)] = {
                "value_count": (df.value_counts or {}).get(fid),
                "null_count": (df.null_value_counts or {}).get(fid),
                "nan_count": (df.nan_value_counts or {}).get(fid),
                "column_size": (df.column_sizes or {}).get(fid),
                "min": value_json(t, conversions.from_bytes(t, lo)) if lo is not None and t is not None and t.is_primitive else None,
                "max": value_json(t, conversions.from_bytes(t, hi)) if hi is not None and t is not None and t.is_primitive else None,
            }
        out["files"].append(
            {
                "path": df.file_path,
                "format": str(df.file_format.value if hasattr(df.file_format, "value") else df.file_format),
                "record_count": df.record_count,
                "size": df.file_size_in_bytes,
                "spec_id": df.spec_id,
                "partition": part,
                "stats": stats,
                "deletes": [d.file_path for d in task.delete_files],
            }
        )
    # main lineage, oldest first, with the live data files a scan sees
    lineage = []
    s = cur
    while s is not None:
        lineage.append(s)
        s = meta.snapshot_by_id(s.parent_snapshot_id) if s.parent_snapshot_id else None
    for s in reversed(lineage):
        live = sorted(t.file.file_path for t in tbl.scan(snapshot_id=s.snapshot_id).plan_files())
        out["snapshots"].append(
            {
                "snapshot_id": s.snapshot_id,
                "parent": s.parent_snapshot_id,
                "sequence_number": s.sequence_number,
                "timestamp_ms": s.timestamp_ms,
                "schema_id": s.schema_id,
                "operation": s.summary.operation.value if s.summary else None,
                "live": live,
            }
        )
    out["all_snapshot_ids"] = [s.snapshot_id for s in meta.snapshots]
    return out


def ts(day, hour=0):
    return dt.datetime(2024, 1, day, hour, tzinfo=None)


def main(out_dir):
    wh = os.path.join(out_dir, "warehouse")
    os.makedirs(wh, exist_ok=True)
    cat = SqlCatalog(
        "fixtures",
        uri=f"sqlite:///{os.path.join(out_dir, 'catalog.db')}",
        warehouse=f"file://{wh}",
    )
    cat.create_namespace("db")
    expect = {}

    # 1. unpartitioned v2, many primitive types, two appends, a CoW delete,
    #    a tag and a branch, and a rolled-back snapshot.
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "name", StringType()),
        NestedField(3, "flag", BooleanType()),
        NestedField(4, "f32", FloatType()),
        NestedField(5, "f64", DoubleType()),
        NestedField(6, "amount", DecimalType(10, 2)),
        NestedField(7, "d", DateType()),
        NestedField(8, "ts", TimestampType()),
        NestedField(9, "tstz", TimestamptzType()),
        NestedField(10, "bin", BinaryType()),
        NestedField(11, "i32", IntegerType()),
    )
    t = cat.create_table("db.unpartitioned_v2", schema=schema, properties={"format-version": "2"})
    arrow_schema = t.schema().as_arrow()

    def rows(lo, hi):
        n = hi - lo
        return pa.Table.from_pylist(
            [
                {
                    "id": i,
                    "name": f"name-{i}",
                    "flag": i % 2 == 0,
                    "f32": i * 0.5,
                    "f64": i * 0.25,
                    "amount": decimal.Decimal(i * 100 + 1).scaleb(-2),
                    "d": dt.date(2024, 1, 1) + dt.timedelta(days=i),
                    "ts": dt.datetime(2024, 1, 1) + dt.timedelta(hours=i),
                    "tstz": dt.datetime(2024, 1, 1, tzinfo=UTC) + dt.timedelta(minutes=i),
                    "bin": bytes([i % 256]),
                    "i32": None if i % 3 == 0 else i,
                }
                for i in range(lo, lo + n)
            ],
            schema=arrow_schema,
        )

    t.append(rows(0, 10))
    t.append(rows(10, 25))
    first_two = t.current_snapshot().snapshot_id
    t.delete("id < 3")  # copy-on-write rewrite of the first file
    keep = t.current_snapshot().snapshot_id
    t.manage_snapshots().create_tag(first_two, "before_delete", max_ref_age_ms=86_400_000).commit()
    t.manage_snapshots().create_branch(first_two, "side").commit()
    t.append(rows(100, 105))  # then rolled back: unreachable
    t.manage_snapshots().rollback_to_snapshot(keep).commit()
    t = cat.load_table("db.unpartitioned_v2")
    expect["unpartitioned_v2"] = describe(t, "unpartitioned_v2")

    # 2. identity + day partitioning
    schema = Schema(
        NestedField(1, "id", LongType()),
        NestedField(2, "region", StringType()),
        NestedField(3, "ts", TimestamptzType()),
    )
    spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="region"),
        PartitionField(source_id=3, field_id=1001, transform=DayTransform(), name="ts_day"),
    )
    t = cat.create_table("db.partitioned", schema=schema, partition_spec=spec)
    data = pa.Table.from_pylist(
        [
            {"id": i, "region": ["eu", "us"][i % 2], "ts": dt.datetime(2024, 3, 1 + i % 3, tzinfo=UTC)}
            for i in range(12)
        ],
        schema=t.schema().as_arrow(),
    )
    t.append(data)
    expect["partitioned"] = describe(t, "partitioned")

    # 3. partition evolution: identity(category) -> + bucket[4](id), truncate[2](code)
    schema = Schema(
        NestedField(1, "id", LongType()),
        NestedField(2, "category", StringType()),
        NestedField(3, "code", StringType()),
    )
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category"))
    t = cat.create_table("db.partition_evolution", schema=schema, partition_spec=spec)
    mk = lambda lo: pa.Table.from_pylist(
        [{"id": i, "category": ["a", "b"][i % 2], "code": f"c{i:03d}"} for i in range(lo, lo + 6)],
        schema=t.schema().as_arrow(),
    )
    t.append(mk(0))
    with t.update_spec() as u:
        u.add_field("id", BucketTransform(4), "id_bucket")
        u.add_field("code", TruncateTransform(2), "code_trunc")
    t = cat.load_table("db.partition_evolution")
    t.append(mk(100))
    expect["partition_evolution"] = describe(t, "partition_evolution")

    # 4. schema evolution: add, rename, drop, widen int -> long
    schema = Schema(
        NestedField(1, "id", IntegerType()),
        NestedField(2, "old_name", StringType()),
        NestedField(3, "dropme", StringType()),
    )
    t = cat.create_table("db.schema_evolution", schema=schema)
    t.append(
        pa.Table.from_pylist(
            [{"id": i, "old_name": f"n{i}", "dropme": "x"} for i in range(5)], schema=t.schema().as_arrow()
        )
    )
    with t.update_schema() as u:
        u.add_column("added", DoubleType())
        u.rename_column("old_name", "new_name")
        u.delete_column("dropme")
        u.update_column("id", LongType())
    t = cat.load_table("db.schema_evolution")
    t.append(
        pa.Table.from_pylist(
            [{"id": 10_000_000_000 + i, "new_name": f"m{i}", "added": i * 1.5} for i in range(3)],
            schema=t.schema().as_arrow(),
        )
    )
    expect["schema_evolution"] = describe(t, "schema_evolution")

    # 5. nested struct / list / map
    schema = Schema(
        NestedField(1, "id", LongType()),
        NestedField(
            2,
            "loc",
            StructType(NestedField(3, "lat", DoubleType()), NestedField(4, "lon", DoubleType())),
        ),
        NestedField(5, "tags", ListType(element_id=6, element_type=StringType(), element_required=False)),
        NestedField(
            7,
            "attrs",
            MapType(key_id=8, key_type=StringType(), value_id=9, value_type=LongType(), value_required=False),
        ),
    )
    t = cat.create_table("db.nested", schema=schema)
    t.append(
        pa.Table.from_pylist(
            [
                {"id": i, "loc": {"lat": 1.0 * i, "lon": -1.0 * i}, "tags": ["a", f"t{i}"], "attrs": {"k": i}}
                for i in range(4)
            ],
            schema=t.schema().as_arrow(),
        )
    )
    expect["nested"] = describe(t, "nested")

    # 6. name mapping: plain parquet without field ids, registered with add_files
    schema = Schema(
        NestedField(1, "id", LongType()),
        NestedField(2, "label", StringType()),
        NestedField(3, "point", StructType(NestedField(4, "x", LongType()), NestedField(5, "y", LongType()))),
    )
    t = cat.create_table("db.name_mapped", schema=schema)
    os.makedirs(os.path.join(wh, "external"), exist_ok=True)
    paths = []
    for k in range(2):
        p = os.path.join(wh, "external", f"plain-{k}.parquet")
        pq.write_table(
            pa.table(
                {
                    "id": pa.array([k * 10 + i for i in range(3)], pa.int64()),
                    "label": pa.array([f"l{i}" for i in range(3)]),
                    "point": pa.array([{"x": i, "y": -i} for i in range(3)]),
                }
            ),
            p,
        )
        paths.append(f"file://{p}")
    t.add_files(paths)
    t = cat.load_table("db.name_mapped")
    expect["name_mapped"] = describe(t, "name_mapped")

    # 7. v1 table, identity partitioned, two appends
    schema = Schema(NestedField(1, "id", LongType()), NestedField(2, "p", IntegerType()))
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="p"))
    t = cat.create_table("db.v1_table", schema=schema, partition_spec=spec, properties={"format-version": "1"})
    for lo in (0, 10):
        t.append(
            pa.Table.from_pylist([{"id": lo + i, "p": i % 2} for i in range(4)], schema=t.schema().as_arrow())
        )
    expect["v1_table"] = describe(t, "v1_table")

    # 8. v3 table (row lineage, nanosecond timestamps), when pyiceberg can write it
    try:
        schema = Schema(NestedField(1, "id", LongType()), NestedField(2, "tsn", TimestampNanoType()))
        t = cat.create_table("db.v3_table", schema=schema, properties={"format-version": "3"})
        t.append(
            pa.Table.from_pylist(
                [{"id": i, "tsn": dt.datetime(2024, 1, 1) + dt.timedelta(seconds=i)} for i in range(3)],
                schema=pa.schema([pa.field("id", pa.int64()), pa.field("tsn", pa.timestamp("ns"))]),
            )
        )
        expect["v3_table"] = describe(cat.load_table("db.v3_table"), "v3_table")
    except Exception as e:  # pyiceberg version without v3 writes
        print(f"skipping v3_table: {e}", file=sys.stderr)
        shutil.rmtree(os.path.join(wh, "db", "v3_table"), ignore_errors=True)

    with open(os.path.join(out_dir, "expect.json"), "w") as f:
        json.dump(expect, f, indent=1, default=str)


if __name__ == "__main__":
    main(sys.argv[1])
