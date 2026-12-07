#!/usr/bin/env python3
"""Read a source table's current state with an independent reference library and write it
to one Parquet file, for comparing against what DuckDB reads from the migrated DuckLake table.

  /opt/dlm-venv/bin/python scripts/reference_reader.py --format iceberg|delta|hudi|hive|orc \
      --location <url-or-path> [--metadata <metadata.json>] [--partitions <json>] [--as-of <id>] \
      --out <file.parquet>

Readers (all apply deletes as part of the scan):
  iceberg  pyiceberg StaticTable (position deletes, DVs and equality deletes as far as the
           installed pyiceberg supports them). --metadata picks the metadata JSON (absolute, or
           relative to --location); without it the Hadoop-catalog version-hint.text or the
           highest vN.metadata.json / NNNNN-*.metadata.json under metadata/ is used.
  delta    deltalake (delta-rs) DeltaTable latest version.
  hudi     hudi-rs (`hudi` package) snapshot read.
  orc      pyarrow.dataset over ORC files (a file or a directory); --partitions as for hive.
           Used by dlm-rewrite to stage ORC tables as Parquet (DuckDB has no ORC reader here).
  hive     pyarrow.dataset over Parquet; --partitions is JSON (inline or a file path):
           {"flavor": "hive", "fields": [{"name": "dt", "type": "date"}, ...]}
           or a list of fields. Types: string, int, bigint/long, smallint, tinyint, boolean,
           float, double, date, timestamp, decimal(p,s).

--as-of <id> reads a historical state instead (time-travel validation): an Iceberg snapshot id
(pyiceberg scan(snapshot_id=...), the table's schema as of that snapshot) or a Delta version
(DeltaTable(version=...)). Other formats refuse it.

Exit codes: 0 ok, 2 feature not supported by that reader (message starts with UNSUPPORTED),
1 any other error. Large/view Arrow types are normalised to their plain counterparts
(large_string -> string, string_view -> string, ...) so outputs compare cleanly; pass
--keep-arrow-types to skip that.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import sys
from urllib.parse import unquote, urlparse

import pyarrow as pa
import pyarrow.parquet as pq

EXIT_UNSUPPORTED = 2


class Unsupported(Exception):
    pass


def local_path(loc: str) -> str | None:
    u = urlparse(loc)
    if u.scheme in ("", "file"):
        return unquote(u.path) if u.scheme else loc
    return None


def to_uri(loc: str) -> str:
    u = urlparse(loc)
    if u.scheme:
        return loc
    return "file://" + os.path.abspath(loc)


# ----------------------------------------------------------------------------- iceberg


def find_iceberg_metadata(location: str, metadata: str | None) -> str:
    base = local_path(location)
    if metadata:
        if urlparse(metadata).scheme or os.path.isabs(metadata):
            return metadata
        if base is None:
            return location.rstrip("/") + "/" + metadata
        return os.path.join(base, metadata)
    if base is None:
        raise Unsupported("remote iceberg location needs --metadata (no listing for object stores here)")
    mdir = os.path.join(base, "metadata")
    hint = os.path.join(mdir, "version-hint.text")
    if os.path.exists(hint):
        v = open(hint).read().strip()
        for cand in (f"v{v}.metadata.json", f"v{v}.gz.metadata.json"):
            if os.path.exists(os.path.join(mdir, cand)):
                return os.path.join(mdir, cand)

    def version(p: str) -> int:
        m = re.match(r"v?(\d+)", os.path.basename(p))
        return int(m.group(1)) if m else -1

    cands = sorted(glob.glob(os.path.join(mdir, "*.metadata.json")), key=version)
    if not cands:
        raise FileNotFoundError(f"no *.metadata.json under {mdir}")
    return cands[-1]


def read_iceberg(args) -> pa.Table:
    from pyiceberg.table import StaticTable

    meta = find_iceberg_metadata(args.location, args.metadata)
    table = StaticTable.from_metadata(to_uri(meta) if local_path(meta) else meta)
    if args.as_of is not None:
        snapshot_id = int(args.as_of)
        if table.metadata.snapshot_by_id(snapshot_id) is None:
            raise ValueError(f"snapshot {snapshot_id} is not in {meta}")
        try:
            return table.scan(snapshot_id=snapshot_id).to_arrow()
        except NotImplementedError as e:
            raise Unsupported(f"pyiceberg: {e}") from e
    if table.metadata.current_snapshot_id is None:
        return table.schema().as_arrow().empty_table()
    try:
        return table.scan().to_arrow()
    except NotImplementedError as e:
        raise Unsupported(f"pyiceberg: {e}") from e
    except ValueError as e:
        msg = str(e)
        if "not" in msg.lower() and ("support" in msg.lower() or "implement" in msg.lower()):
            raise Unsupported(f"pyiceberg: {msg}") from e
        raise


# ----------------------------------------------------------------------------- delta


def read_delta(args) -> pa.Table:
    from deltalake import DeltaTable

    try:
        if args.as_of is not None:
            dt = DeltaTable(to_uri(args.location), version=int(args.as_of))
        else:
            dt = DeltaTable(to_uri(args.location))
        try:
            # The DataFusion engine handles deletion vectors and column mapping; the pyarrow
            # dataset path (to_pyarrow_table) refuses both.
            from deltalake import QueryBuilder
        except ImportError:
            return dt.to_pyarrow_table()
        res = QueryBuilder().register("t", dt).execute("select * from t")
        # QueryBuilder returns an arro3 reader; convert through the Arrow C stream interface.
        return pa.table(res.read_all() if hasattr(res, "read_all") else res)
    except Exception as e:  # deltalake raises DeltaProtocolError for unsupported features
        name = type(e).__name__
        if "Protocol" in name or "unsupported" in str(e).lower() or "not supported" in str(e).lower():
            raise Unsupported(f"deltalake {name}: {e}") from e
        raise


# ----------------------------------------------------------------------------- hudi


def read_hudi(args) -> pa.Table:
    from hudi import HudiTableBuilder

    try:
        table = HudiTableBuilder.from_base_uri(to_uri(args.location)).build()
        # hudi 0.6 renamed read_snapshot() to read().
        read = getattr(table, "read_snapshot", None) or table.read
        batches = read()
    except Exception as e:  # noqa: BLE001
        if "unsupported" in str(e).lower() or "not supported" in str(e).lower():
            raise Unsupported(f"hudi-rs: {e}") from e
        raise
    if not batches:
        schema = table.get_schema() if hasattr(table, "get_schema") else pa.schema([])
        return schema.empty_table()
    return pa.Table.from_batches(batches)


# ----------------------------------------------------------------------------- hive

_TYPES = {
    "string": pa.string(), "varchar": pa.string(), "int": pa.int32(), "integer": pa.int32(),
    "bigint": pa.int64(), "long": pa.int64(), "smallint": pa.int16(), "tinyint": pa.int8(),
    "boolean": pa.bool_(), "bool": pa.bool_(), "float": pa.float32(), "double": pa.float64(),
    "date": pa.date32(), "timestamp": pa.timestamp("us"),
}


def hive_type(t: str) -> pa.DataType:
    t = t.strip().lower()
    m = re.fullmatch(r"decimal\((\d+),\s*(\d+)\)", t)
    if m:
        return pa.decimal128(int(m.group(1)), int(m.group(2)))
    if t not in _TYPES:
        raise Unsupported(f"hive partition type {t!r}")
    return _TYPES[t]


def read_hive(args, file_format: str = "parquet") -> pa.Table:
    import pyarrow.dataset as ds

    partitioning = None
    if args.partitions:
        raw = args.partitions
        spec = json.load(open(raw)) if os.path.exists(raw) else json.loads(raw)
        if isinstance(spec, dict) and "partitions" in spec:  # a fixtures.json
            spec = spec["partitions"]
        fields = spec["fields"] if isinstance(spec, dict) else spec
        flavor = spec.get("flavor", "hive") if isinstance(spec, dict) else "hive"
        if flavor != "hive":
            raise Unsupported(f"partition flavor {flavor!r}")
        schema = pa.schema([(f["name"], hive_type(f["type"])) for f in fields])
        partitioning = ds.partitioning(schema, flavor="hive")
    path = local_path(args.location)
    src = path if path is not None else args.location
    dataset = ds.dataset(src, format=file_format, partitioning=partitioning,
                         exclude_invalid_files=True, ignore_prefixes=[".", "_"])
    return dataset.to_table()


def read_orc(args) -> pa.Table:
    return read_hive(args, file_format="orc")


# ----------------------------------------------------------------------------- output


def normalise_type(t: pa.DataType) -> pa.DataType:
    if pa.types.is_large_string(t) or getattr(pa.types, "is_string_view", lambda _: False)(t):
        return pa.string()
    if pa.types.is_large_binary(t) or getattr(pa.types, "is_binary_view", lambda _: False)(t):
        return pa.binary()
    if pa.types.is_large_list(t) or getattr(pa.types, "is_list_view", lambda _: False)(t) \
            or getattr(pa.types, "is_large_list_view", lambda _: False)(t):
        return pa.list_(t.value_field.with_type(normalise_type(t.value_type)))
    if pa.types.is_list(t):
        return pa.list_(t.value_field.with_type(normalise_type(t.value_type)))
    if pa.types.is_fixed_size_list(t):
        return pa.list_(t.value_field.with_type(normalise_type(t.value_type)), t.list_size)
    if pa.types.is_map(t):
        return pa.map_(t.key_field.with_type(normalise_type(t.key_type)),
                       t.item_field.with_type(normalise_type(t.item_type)), t.keys_sorted)
    if pa.types.is_struct(t):
        return pa.struct([t.field(i).with_type(normalise_type(t.field(i).type)) for i in range(t.num_fields)])
    if pa.types.is_dictionary(t):
        return normalise_type(t.value_type)
    return t


def normalise(table: pa.Table) -> pa.Table:
    schema = pa.schema([f.with_type(normalise_type(f.type)) for f in table.schema],
                       metadata=table.schema.metadata)
    return table if schema.equals(table.schema) else table.cast(schema)


READERS = {"iceberg": read_iceberg, "delta": read_delta, "hudi": read_hudi, "hive": read_hive, "orc": read_orc}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--format", required=True, choices=sorted(READERS))
    ap.add_argument("--location", required=True)
    ap.add_argument("--metadata")
    ap.add_argument("--partitions")
    ap.add_argument("--as-of", help="Iceberg snapshot id or Delta version to read instead of the latest state")
    ap.add_argument("--out", required=True)
    ap.add_argument("--keep-arrow-types", action="store_true")
    args = ap.parse_args()
    if args.metadata and args.format != "iceberg":
        print("--metadata only applies to --format iceberg", file=sys.stderr)
        return 1
    if args.as_of is not None and args.format not in ("iceberg", "delta"):
        print(f"UNSUPPORTED ({args.format}): --as-of applies to iceberg and delta only", file=sys.stderr)
        return EXIT_UNSUPPORTED
    try:
        table = READERS[args.format](args)
    except Unsupported as e:
        print(f"UNSUPPORTED ({args.format}): {e}", file=sys.stderr)
        return EXIT_UNSUPPORTED
    except Exception as e:  # noqa: BLE001
        print(f"ERROR ({args.format}): {type(e).__name__}: {e}", file=sys.stderr)
        return 1
    if not args.keep_arrow_types:
        table = normalise(table)
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    pq.write_table(table, args.out)
    print(json.dumps({"format": args.format, "rows": table.num_rows,
                      "columns": table.column_names, "out": args.out}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
