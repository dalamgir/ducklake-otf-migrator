#!/usr/bin/env python3
"""Fixtures for dlm-rewrite integration tests (crates/dlm-rewrite/tests/rewrite_duckdb.rs).

  /opt/dlm-venv/bin/python scripts/fixtures/make_rewrite_fixtures.py --out <dir>

Writes, under <dir>:
  orc/part-0.orc, orc/part-1.orc     an ORC table written by pyarrow (DuckDB has no ORC reader here)
  csv/a.csv, csv/b.csv               a Hive-style text table with a header
  nonkv/<yyyy>/<mm>/<region>/*.parquet
                                     Parquet files in a non-k=v layout; the partition columns (dt,
                                     region) are NOT in the files, only in nonkv/catalog.json
  nonkv/catalog.json                 {"partitions": [{"values": {"dt": "...", "region": "..."},
                                     "files": ["<abs path>", ...]}]}
  expected/{orc,csv,nonkv}.parquet   the same rows written straight from the in-memory tables, as
                                     the independent truth for parity checks
Prints a JSON summary (row counts) on stdout.
"""

from __future__ import annotations

import argparse
import datetime as dt
import decimal
import json
import os

import pyarrow as pa
import pyarrow.csv as pcsv
import pyarrow.orc as orc
import pyarrow.parquet as pq


def orc_tables() -> list[pa.Table]:
    schema = pa.schema([
        ("id", pa.int64()),
        ("name", pa.string()),
        ("amount", pa.decimal128(10, 2)),
        ("day", pa.date32()),
        ("ts", pa.timestamp("us")),
        ("score", pa.float64()),
        ("tags", pa.list_(pa.string())),
    ])
    out = []
    for part in range(2):
        rows = range(part * 60, part * 60 + 60)
        out.append(pa.table({
            "id": [i for i in rows],
            "name": [None if i % 11 == 0 else f"n{i}" for i in rows],
            "amount": [decimal.Decimal(i * 7) / 100 for i in rows],
            "day": [dt.date(2024, 1, 1) + dt.timedelta(days=i % 40) for i in rows],
            "ts": [dt.datetime(2024, 1, 1, 0, 0, 0) + dt.timedelta(seconds=i * 3601, microseconds=i) for i in rows],
            "score": [float("nan") if i == 7 else (None if i % 13 == 0 else i / 3) for i in rows],
            "tags": [None if i % 17 == 0 else [f"t{i % 3}", f"u{i % 5}"][: i % 3] for i in rows],
        }, schema=schema))
    return out


def csv_tables() -> list[pa.Table]:
    out = []
    for part in range(2):
        rows = range(part * 25, part * 25 + 25)
        out.append(pa.table({
            "id": pa.array(list(rows), pa.int64()),
            "label": pa.array([None if i % 6 == 0 else f"label, {i}" for i in rows], pa.string()),
            "qty": pa.array([i * 3 - 20 for i in rows], pa.int32()),
            "price": pa.array([i + 0.25 for i in rows], pa.float64()),
            "day": pa.array([dt.date(2023, 12, 30) + dt.timedelta(days=i) for i in rows], pa.date32()),
            "ok": pa.array([i % 2 == 0 for i in rows], pa.bool_()),
        }))
    return out


def nonkv(root: str) -> tuple[pa.Table, dict]:
    parts = [
        (dt.date(2024, 1, 1), "eu"), (dt.date(2024, 1, 1), "us"),
        (dt.date(2024, 2, 1), "eu"), (dt.date(2024, 3, 1), "apac"),
    ]
    catalog = {"partitions": []}
    expected = []
    n = 0
    for pi, (day, region) in enumerate(parts):
        d = os.path.join(root, f"{day.year:04d}", f"{day.month:02d}", region)
        os.makedirs(d, exist_ok=True)
        files = []
        for fi in range(2 if pi % 2 == 0 else 1):
            k = 10 + pi * 3 + fi
            data = {
                "id": pa.array(range(n, n + k), pa.int64()),
                "event": pa.array([f"e{(n + j) % 4}" for j in range(k)], pa.string()),
            }
            # The newest partition's files gained a column; older files lack it.
            if pi == len(parts) - 1:
                data["weight"] = pa.array([j * 0.5 for j in range(k)], pa.float64())
            t = pa.table(data)
            path = os.path.join(d, f"part-{fi}.parquet")
            pq.write_table(t, path)
            files.append(path)
            full = t
            if "weight" not in data:
                full = full.append_column("weight", pa.array([None] * k, pa.float64()))
            full = full.append_column("dt", pa.array([day] * k, pa.date32()))
            full = full.append_column("region", pa.array([region] * k, pa.string()))
            expected.append(full)
            n += k
        catalog["partitions"].append({"values": {"dt": day.isoformat(), "region": region}, "files": files})
    return pa.concat_tables(expected), catalog


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    out = os.path.abspath(a.out)
    for d in ("orc", "csv", "nonkv", "expected"):
        os.makedirs(os.path.join(out, d), exist_ok=True)

    ot = orc_tables()
    for i, t in enumerate(ot):
        orc.write_table(t, os.path.join(out, "orc", f"part-{i}.orc"))
    pq.write_table(pa.concat_tables(ot), os.path.join(out, "expected", "orc.parquet"))

    ct = csv_tables()
    for name, t in zip(("a", "b"), ct):
        pcsv.write_csv(t, os.path.join(out, "csv", f"{name}.csv"))
    pq.write_table(pa.concat_tables(ct), os.path.join(out, "expected", "csv.parquet"))

    nt, catalog = nonkv(os.path.join(out, "nonkv"))
    with open(os.path.join(out, "nonkv", "catalog.json"), "w") as f:
        json.dump(catalog, f, indent=1)
    pq.write_table(nt, os.path.join(out, "expected", "nonkv.parquet"))

    print(json.dumps({"orc": sum(t.num_rows for t in ot), "csv": sum(t.num_rows for t in ct),
                      "nonkv": nt.num_rows, "out": out}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
