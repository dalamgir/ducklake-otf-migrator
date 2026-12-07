#!/usr/bin/env python3
"""Write Iceberg, Delta and Hive source-table fixtures with Spark for ducklake-migrate tests.

Layout (DLM_FIXTURES, default /tmp/dlm-fixtures):
  iceberg/<table>/   Hadoop-catalog tables (catalog `local`, warehouse = DLM_FIXTURES,
                     namespace `iceberg`), metadata/vN.metadata.json + version-hint.text
  delta/<table>/     path-based Delta tables
  hive/<table>/      plain Parquet with Hive-style partition directories
  hudi/<table>/      path-based Hudi tables (only with --hudi; Hudi 1.1, own Spark session)
  <fmt>/<table>/fixtures.json   expected live state (row_count, id_sum from Spark) + features
  fixtures.json      index of every table

Run with the /opt/dlm-venv python (pyspark 3.5) and the jars in /opt/dlm-toolchain/jars:
  /opt/dlm-venv/bin/python scripts/fixtures/make_spark_fixtures.py [--only iceberg,delta,hive]
      [--tables v2_nested,dv] [--clean] [--hudi]

--hudi also builds the Hudi tables (hudi-spark3.5-bundle, downloaded into DLM_JARS). Hudi needs
its own SparkSession (HoodieCatalog as spark_catalog, Kryo), so that group runs in a child process.
"""

from __future__ import annotations

import argparse
import datetime as dt
import glob
import json
import os
import shutil
import sys
import traceback

ICEBERG_VERSION = "1.10.2"
DELTA_VERSION = "3.3.3"
JAR_DIR = os.environ.get("DLM_JARS", "/opt/dlm-toolchain/jars")
JARS = [
    f"iceberg-spark-runtime-3.5_2.12-{ICEBERG_VERSION}.jar",
    f"delta-spark_2.12-{DELTA_VERSION}.jar",
    f"delta-storage-{DELTA_VERSION}.jar",
]
HUDI_VERSION = "1.1.1"
HUDI_JAR = f"hudi-spark3.5-bundle_2.12-{HUDI_VERSION}.jar"
MAVEN = "https://repo1.maven.org/maven2"
JAR_URLS = {
    JARS[0]: f"{MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/{ICEBERG_VERSION}/{JARS[0]}",
    JARS[1]: f"{MAVEN}/io/delta/delta-spark_2.12/{DELTA_VERSION}/{JARS[1]}",
    JARS[2]: f"{MAVEN}/io/delta/delta-storage/{DELTA_VERSION}/{JARS[2]}",
    HUDI_JAR: f"{MAVEN}/org/apache/hudi/hudi-spark3.5-bundle_2.12/{HUDI_VERSION}/{HUDI_JAR}",
}

MOR = (
    "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', "
    "'write.merge.mode'='merge-on-read'"
)

ROOT = os.path.abspath(os.environ.get("DLM_FIXTURES", "/tmp/dlm-fixtures"))
INDEX: list[dict] = []
FAILURES: list[str] = []


def ensure_jars(jars: list[str] = JARS) -> list[str]:
    import urllib.request

    os.makedirs(JAR_DIR, exist_ok=True)
    paths = []
    for j in jars:
        p = os.path.join(JAR_DIR, j)
        if not os.path.exists(p):
            print(f"downloading {JAR_URLS[j]}", flush=True)
            urllib.request.urlretrieve(JAR_URLS[j], p + ".part")
            os.rename(p + ".part", p)
        paths.append(p)
    return paths


def java_opens() -> str:
    return " ".join(
        f"--add-opens=java.base/{p}=ALL-UNNAMED"
        for p in [
            "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net",
            "java.nio", "java.util", "java.util.concurrent", "java.util.concurrent.atomic",
            "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar",
        ]
    )


def make_spark():
    from pyspark.sql import SparkSession

    jars = ensure_jars()
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("dlm-fixtures")
        .config("spark.jars", ",".join(jars))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", ROOT)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "2g")
        .config("spark.driver.extraJavaOptions", java_opens() + " -Duser.timezone=UTC")
        .config("spark.sql.warehouse.dir", os.path.join(ROOT, "_spark_warehouse"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def make_hudi_spark():
    from pyspark.sql import SparkSession

    jars = ensure_jars([HUDI_JAR])
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("dlm-fixtures-hudi")
        .config("spark.jars", ",".join(jars))
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", "2g")
        .config("spark.driver.extraJavaOptions", java_opens() + " -Duser.timezone=UTC")
        .config("spark.sql.warehouse.dir", os.path.join(ROOT, "_spark_warehouse_hudi"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# --------------------------------------------------------------------------- helpers


def stats(spark, table_expr: str, id_col: str = "id") -> dict:
    row = spark.sql(f"SELECT count(*) AS c, sum({id_col}) AS s FROM {table_expr}").collect()[0]
    return {"row_count": int(row["c"]), "id_sum": int(row["s"]) if row["s"] is not None else None}


def iceberg_meta(path: str) -> str | None:
    hint = os.path.join(path, "metadata", "version-hint.text")
    if os.path.exists(hint):
        v = open(hint).read().strip()
        m = os.path.join(path, "metadata", f"v{v}.metadata.json")
        if os.path.exists(m):
            return m
    ms = sorted(glob.glob(os.path.join(path, "metadata", "v*.metadata.json")),
                key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))
    return ms[-1] if ms else None


def record(fmt: str, name: str, path: str, st: dict, **extra) -> None:
    entry = {
        "format": fmt,
        "name": name,
        "location": "file://" + path,
        "relative_path": f"{fmt}/{name}",
        **st,
        **extra,
    }
    if fmt == "iceberg":
        m = iceberg_meta(path)
        entry["metadata"] = os.path.relpath(m, path) if m else None
        if m:
            md = json.load(open(m))
            entry["format_version"] = md.get("format-version")
            entry["current_snapshot_id"] = md.get("current-snapshot-id")
            entry["snapshot_count"] = len(md.get("snapshots", []))
    with open(os.path.join(path, "fixtures.json"), "w") as f:
        json.dump(entry, f, indent=2, default=str)
    INDEX.append(entry)
    print(f"  -> {fmt}/{name}: {st}", flush=True)


def ice(name: str) -> str:
    return f"local.iceberg.{name}"


def ice_path(name: str) -> str:
    return os.path.join(ROOT, "iceberg", name)


def delete_file_targets(spark, name: str) -> dict:
    """For MoR tables: delete files -> number of distinct data files they reference."""
    try:
        rows = spark.sql(
            f"SELECT delete_file_path, count(DISTINCT file_path) AS n, count(*) AS rows "
            f"FROM {ice(name)}.position_deletes GROUP BY delete_file_path"
        ).collect()
        return {os.path.basename(r["delete_file_path"]): {"targets": r["n"], "positions": r["rows"]}
                for r in rows}
    except Exception as e:  # noqa: BLE001
        return {"error": str(e).splitlines()[0]}


def delete_files_summary(spark, name: str) -> list[dict]:
    rows = spark.sql(
        f"SELECT content, file_format, record_count, file_path, referenced_data_file "
        f"FROM {ice(name)}.delete_files"
    ).collect()
    return [
        {"content": {1: "position", 2: "equality"}.get(r["content"], r["content"]),
         "format": r["file_format"], "records": r["record_count"],
         "file": os.path.basename(r["file_path"]),
         "referenced_data_file": os.path.basename(r["referenced_data_file"]) if r["referenced_data_file"] else None}
        for r in rows
    ]


BASE_COLS = """
    CAST(id AS BIGINT) AS id,
    concat('name_', CAST(id AS STRING)) AS name,
    element_at(array('red','green','blue','black'), CAST(id % 4 AS INT) + 1) AS category,
    CAST(id * 1.25 AS DECIMAL(12,2)) AS amount,
    timestamp_seconds(1704067200 + id * 3607) AS ts
"""


def base_df(spark, start: int, end: int, parts: int = 1):
    return spark.range(start, end, 1, parts).selectExpr(*[c.strip() for c in BASE_COLS.split(",\n")])


# --------------------------------------------------------------------------- iceberg


def ice_v1_simple(spark):
    n = "v1_simple"
    spark.sql(f"""CREATE TABLE {ice(n)} (id BIGINT, name STRING, category STRING,
        amount DECIMAL(12,2), ts TIMESTAMP) USING iceberg
        TBLPROPERTIES ('format-version'='1')""")
    base_df(spark, 0, 100).writeTo(ice(n)).append()
    base_df(spark, 100, 150).writeTo(ice(n)).append()
    record("iceberg", n, ice_path(n), stats(spark, ice(n)), features=["v1", "appends"])


def ice_v2_unpartitioned(spark):
    n = "v2_unpartitioned"
    spark.sql(f"""CREATE TABLE {ice(n)} (
        id BIGINT, b BOOLEAN, i INT, l BIGINT, f FLOAT, d DOUBLE, dec DECIMAL(18,4),
        dt DATE, ts TIMESTAMP, ts_ntz TIMESTAMP_NTZ, s STRING, bin BINARY)
        USING iceberg TBLPROPERTIES ('format-version'='2')""")
    for start in (0, 200):
        spark.sql(f"""INSERT INTO {ice(n)} SELECT
            id, id % 2 = 0, CAST(id AS INT), id * 1000000007, CAST(id / 3 AS FLOAT), id / 7.0,
            CAST(id * 3.1415 AS DECIMAL(18,4)), date_add(DATE'2024-01-01', CAST(id AS INT)),
            timestamp_seconds(1704067200 + id * 61),
            CAST(timestamp_seconds(1704067200 + id * 61) AS TIMESTAMP_NTZ),
            CASE WHEN id % 10 = 0 THEN NULL ELSE concat('s', CAST(id AS STRING)) END,
            CAST(concat('b', CAST(id AS STRING)) AS BINARY)
            FROM range({start}, {start + 200})""")
    record("iceberg", n, ice_path(n), stats(spark, ice(n)), features=["v2", "all primitive types", "nulls"])


def ice_v2_partitioned(spark):
    n = "v2_partitioned"
    spark.sql(f"""CREATE TABLE {ice(n)} (id BIGINT, name STRING, category STRING,
        amount DECIMAL(12,2), ts TIMESTAMP) USING iceberg
        PARTITIONED BY (category, days(ts), bucket(8, id), truncate(4, name))
        TBLPROPERTIES ('format-version'='2')""")
    base_df(spark, 0, 300).writeTo(ice(n)).append()
    base_df(spark, 300, 400).writeTo(ice(n)).append()
    record("iceberg", n, ice_path(n), stats(spark, ice(n)),
           features=["v2", "identity", "day", "bucket[8]", "truncate[4]"])


def ice_v2_pos_deletes(spark):
    n = "v2_pos_deletes"
    spark.sql(f"""CREATE TABLE {ice(n)} (id BIGINT, name STRING, category STRING,
        amount DECIMAL(12,2), ts TIMESTAMP) USING iceberg
        TBLPROPERTIES ('format-version'='2', {MOR}, 'write.delete.granularity'='partition',
                       'write.distribution-mode'='none')""")
    base_df(spark, 0, 1000, parts=4).writeTo(ice(n)).append()  # 4 data files
    old = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", "1")
    try:
        spark.sql(f"DELETE FROM {ice(n)} WHERE id % 7 = 0")  # one delete file, 4 targets
        spark.sql(f"DELETE FROM {ice(n)} WHERE id BETWEEN 100 AND 120")  # second delete file
        spark.sql(f"UPDATE {ice(n)} SET name = concat(name, '_u') WHERE id % 50 = 1")
    finally:
        spark.conf.set("spark.sql.shuffle.partitions", old)
    record("iceberg", n, ice_path(n), stats(spark, ice(n)),
           features=["v2", "merge-on-read", "position deletes", "multi-target delete file", "update"],
           delete_files=delete_file_targets(spark, n))


def ice_v3_dv(spark):
    n = "v3_dv"
    spark.sql(f"""CREATE TABLE {ice(n)} (id BIGINT, name STRING, category STRING,
        amount DECIMAL(12,2), ts TIMESTAMP) USING iceberg PARTITIONED BY (category)
        TBLPROPERTIES ('format-version'='3', {MOR})""")
    base_df(spark, 0, 1000, parts=2).writeTo(ice(n)).append()
    spark.sql(f"DELETE FROM {ice(n)} WHERE id % 5 = 0")
    spark.sql(f"DELETE FROM {ice(n)} WHERE id % 3 = 0")  # second DV on files that have one
    record("iceberg", n, ice_path(n), stats(spark, ice(n)),
           features=["v3", "deletion vectors", "DV replaced by merged DV"],
           delete_files=delete_files_summary(spark, n))


def ice_v2_partition_evolution(spark):
    n = "v2_partition_evolution"
    spark.sql(f"""CREATE TABLE {ice(n)} (id BIGINT, name STRING, category STRING,
        amount DECIMAL(12,2), ts TIMESTAMP) USING iceberg PARTITIONED BY (category)
        TBLPROPERTIES ('format-version'='2', {MOR})""")
    base_df(spark, 0, 200).writeTo(ice(n)).append()
    spark.sql(f"ALTER TABLE {ice(n)} ADD PARTITION FIELD days(ts)")
    base_df(spark, 200, 400).writeTo(ice(n)).append()
    spark.sql(f"ALTER TABLE {ice(n)} DROP PARTITION FIELD category")
    base_df(spark, 400, 600).writeTo(ice(n)).append()
    spark.sql(f"DELETE FROM {ice(n)} WHERE id % 9 = 0")
    specs = [r["spec_id"] for r in spark.sql(f"SELECT DISTINCT spec_id FROM {ice(n)}.files").collect()]
    record("iceberg", n, ice_path(n), stats(spark, ice(n)),
           features=["v2", "partition evolution (3 specs)", "deletes across specs"],
           spec_ids_with_files=sorted(specs))


def ice_v2_schema_evolution(spark):
    n = "v2_schema_evolution"
    spark.sql(f"""CREATE TABLE {ice(n)} (id BIGINT, a STRING, b INT, c FLOAT, d STRING)
        USING iceberg TBLPROPERTIES ('format-version'='2', {MOR})""")
    spark.sql(f"""INSERT INTO {ice(n)} SELECT id, concat('a', id), CAST(id AS INT),
        CAST(id / 2 AS FLOAT), concat('d', id) FROM range(0, 100)""")
    spark.sql(f"ALTER TABLE {ice(n)} ADD COLUMN e STRING")
    spark.sql(f"ALTER TABLE {ice(n)} RENAME COLUMN a TO a_renamed")
    spark.sql(f"ALTER TABLE {ice(n)} DROP COLUMN d")
    spark.sql(f"ALTER TABLE {ice(n)} ALTER COLUMN b TYPE BIGINT")
    spark.sql(f"ALTER TABLE {ice(n)} ALTER COLUMN c TYPE DOUBLE")
    spark.sql(f"ALTER TABLE {ice(n)} ALTER COLUMN e FIRST")
    spark.sql(f"ALTER TABLE {ice(n)} ALTER COLUMN c AFTER id")
    spark.sql(f"ALTER TABLE {ice(n)} ADD COLUMN d INT")  # re-added name, new field id
    spark.sql(f"""INSERT INTO {ice(n)} (id, a_renamed, b, c, e, d) SELECT id, concat('a', id),
        id * 10000000000, id / 4.0, concat('e', id), CAST(id AS INT) FROM range(100, 150)""")
    spark.sql(f"DELETE FROM {ice(n)} WHERE id % 10 = 3")
    cols = [f.name for f in spark.table(ice(n)).schema.fields]
    record("iceberg", n, ice_path(n), stats(spark, ice(n)),
           features=["add", "rename", "drop", "int->bigint", "float->double", "reorder",
                     "re-added dropped name", "deletes"],
           final_columns=cols)


def ice_v2_nested(spark):
    n = "v2_nested"
    spark.sql(f"""CREATE TABLE {ice(n)} (id BIGINT,
        st STRUCT<x: INT, y: STRING, inner: STRUCT<z: DOUBLE>>,
        arr ARRAY<INT>, m MAP<STRING, INT>, arr_st ARRAY<STRUCT<k: STRING, v: BIGINT>>,
        m_arr MAP<STRING, ARRAY<STRING>>)
        USING iceberg TBLPROPERTIES ('format-version'='2', {MOR})""")
    spark.sql(f"""INSERT INTO {ice(n)} SELECT id,
        named_struct('x', CAST(id AS INT), 'y', concat('y', id), 'inner', named_struct('z', id / 3.0)),
        CASE WHEN id % 6 = 0 THEN NULL ELSE sequence(0, CAST(id % 4 AS INT)) END,
        map('a', CAST(id AS INT), 'b', CAST(id * 2 AS INT)),
        array(named_struct('k', 'k1', 'v', id), named_struct('k', 'k2', 'v', id + 1)),
        map('l', array(concat('v', id)))
        FROM range(0, 300)""")
    spark.sql(f"DELETE FROM {ice(n)} WHERE id % 4 = 1")
    record("iceberg", n, ice_path(n), stats(spark, ice(n)),
           features=["struct", "nested struct", "list", "map", "list<struct>", "map<list>", "deletes"])


def ice_v2_equality_deletes(spark):
    """Spark cannot write equality deletes; use Iceberg's Java API (GenericAppenderFactory) via py4j,
    the way Flink upsert writers produce them."""
    n = "v2_equality_deletes"
    spark.sql(f"""CREATE TABLE {ice(n)} (id INT, name STRING, category STRING, amount DOUBLE)
        USING iceberg TBLPROPERTIES ('format-version'='2', {MOR})""")
    spark.sql(f"""INSERT INTO {ice(n)} SELECT CAST(id AS INT), concat('name_', id),
        element_at(array('red','green','blue','black'), CAST(id % 4 AS INT) + 1), id * 1.5
        FROM range(0, 500)""")
    jvm = spark._jvm
    gw = spark.sparkContext._gateway
    ice_pkg = jvm.org.apache.iceberg
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, ice(n))
    schema = table.schema()

    def eq_delete(field_names: list[str], rows: list[list], fname: str):
        ids = [schema.findField(f).fieldId() for f in field_names]
        arr = gw.new_array(gw.jvm.int, len(ids))
        for i, v in enumerate(ids):
            arr[i] = v
        jlist = jvm.java.util.ArrayList()
        for f in field_names:
            jlist.add(f)
        del_schema = schema.select(jlist)
        factory = jvm.org.apache.iceberg.data.GenericAppenderFactory(schema, table.spec(), arr, del_schema, None)
        out = table.io().newOutputFile(table.location() + "/data/" + fname)
        enc = ice_pkg.encryption.EncryptedFiles.plainAsEncryptedOutput(out)
        writer = factory.newEqDeleteWriter(enc, ice_pkg.FileFormat.PARQUET, None)
        for r in rows:
            rec = jvm.org.apache.iceberg.data.GenericRecord.create(del_schema)
            for f, v in zip(field_names, r):  # select() keeps table order, so set by name
                rec.setField(f, v)
            writer.write(rec)
        writer.close()
        table.newRowDelta().addDeletes(writer.toDeleteFile()).commit()
        table.refresh()

    eq_delete(["id"], [[i] for i in range(0, 500, 10)], "eq-delete-id-00001.parquet")
    eq_delete(["category", "name"], [["red", "name_4"], ["green", "name_5"], ["blue", "name_999"]],
              "eq-delete-cat-name-00002.parquet")
    # Rows appended after the equality deletes must NOT be deleted (sequence-number rule).
    spark.sql(f"INSERT INTO {ice(n)} VALUES (10, 'name_10', 'blue', 15.0), (20, 'readded', 'red', 1.0)")
    spark.sql(f"REFRESH TABLE {ice(n)}")
    record("iceberg", n, ice_path(n), stats(spark, ice(n)),
           features=["equality deletes (id)", "equality deletes (category,name)",
                     "rows re-added after eq delete stay live"],
           delete_files=delete_files_summary(spark, n))


def ice_name_mapped(spark):
    import pyarrow as pa
    import pyarrow.parquet as pq

    n = "name_mapped"
    src = os.path.join(ROOT, "iceberg", "_name_mapped_src")
    os.makedirs(src, exist_ok=True)
    for k in range(3):
        ids = list(range(k * 100, k * 100 + 100))
        t = pa.table({
            "id": pa.array(ids, pa.int64()),
            "name": pa.array([f"name_{i}" for i in ids], pa.string()),
            "amount": pa.array([i * 0.5 for i in ids], pa.float64()),
        })
        pq.write_table(t, os.path.join(src, f"part-{k}.parquet"))  # no PARQUET:field_id
    spark.sql(f"""CREATE TABLE {ice(n)} (id BIGINT, name STRING, amount DOUBLE) USING iceberg
        TBLPROPERTIES ('format-version'='2', {MOR},
        'schema.name-mapping.default'='[{{"field-id":1,"names":["id"]}},{{"field-id":2,"names":["name"]}},{{"field-id":3,"names":["amount"]}}]')""")
    spark.sql(f"CALL local.system.add_files(table => 'iceberg.{n}', source_table => '`parquet`.`{src}`')")
    spark.sql(f"DELETE FROM {ice(n)} WHERE id % 25 = 0")
    record("iceberg", n, ice_path(n), stats(spark, ice(n)),
           features=["parquet without field ids", "add_files", "schema.name-mapping.default", "deletes"],
           notes="data files live in iceberg/_name_mapped_src/ (outside the table dir)")


def ice_v2_many_snapshots(spark):
    n = "v2_many_snapshots"
    spark.sql(f"""CREATE TABLE {ice(n)} (id BIGINT, name STRING, category STRING,
        amount DECIMAL(12,2), ts TIMESTAMP) USING iceberg PARTITIONED BY (category)
        TBLPROPERTIES ('format-version'='2', {MOR})""")
    history = []
    for k in range(20):
        if k % 4 == 3:
            spark.sql(f"DELETE FROM {ice(n)} WHERE id % 11 = {k % 11}")
            op = "delete"
        elif k % 4 == 2 and k > 2:
            spark.sql(f"UPDATE {ice(n)} SET amount = amount + 1 WHERE id % 13 = {k % 13}")
            op = "update"
        else:
            base_df(spark, k * 50, k * 50 + 50).writeTo(ice(n)).append()
            op = "append"
        st = stats(spark, ice(n))
        sid = spark.sql(f"SELECT snapshot_id FROM {ice(n)}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()[0][0]
        history.append({"step": k, "op": op, "snapshot_id": sid, **st})
    record("iceberg", n, ice_path(n), stats(spark, ice(n)),
           features=["20 snapshots", "appends", "MoR deletes", "MoR updates"], history=history)


ICEBERG = [
    ice_v1_simple, ice_v2_unpartitioned, ice_v2_partitioned, ice_v2_pos_deletes, ice_v3_dv,
    ice_v2_partition_evolution, ice_v2_schema_evolution, ice_v2_nested, ice_v2_equality_deletes,
    ice_name_mapped, ice_v2_many_snapshots,
]

# --------------------------------------------------------------------------- delta


def dpath(name: str) -> str:
    return os.path.join(ROOT, "delta", name)


def dtab(name: str) -> str:
    return f"delta.`{dpath(name)}`"


def delta_create(spark, name: str, cols: str, props: str = "", partition: str = ""):
    p = f"PARTITIONED BY ({partition})" if partition else ""
    tp = f"TBLPROPERTIES ({props})" if props else ""
    spark.sql(f"CREATE TABLE {dtab(name)} ({cols}) USING delta {p} {tp}")


BASE_DDL = "id BIGINT, name STRING, category STRING, amount DECIMAL(12,2), ts TIMESTAMP"


def delta_append(spark, name: str, start: int, end: int, parts: int = 1, merge=False):
    w = base_df(spark, start, end, parts).write.format("delta").mode("append")
    if merge:
        w = w.option("mergeSchema", "true")
    w.save(dpath(name))


def delta_update(spark, name: str, cond: str, sets: dict):
    # SQL UPDATE on a path table hits a scala.MatchError when Iceberg's session extensions are
    # also installed, so go through io.delta.tables.DeltaTable on the JVM side.
    m = spark._jvm.java.util.HashMap()
    for k, v in sets.items():
        m.put(k, v)
    spark._jvm.io.delta.tables.DeltaTable.forPath(spark._jsparkSession, dpath(name)).updateExpr(cond, m)


def delta_simple(spark):
    n = "simple"
    delta_create(spark, n, BASE_DDL)
    delta_append(spark, n, 0, 100)
    delta_append(spark, n, 100, 150)
    record("delta", n, dpath(n), stats(spark, dtab(n)), features=["appends"])


def delta_partitioned(spark):
    n = "partitioned"
    delta_create(spark, n, BASE_DDL + ", dt DATE", partition="category, dt")
    for start in (0, 200):
        spark.sql(f"""INSERT INTO {dtab(n)} SELECT *, CAST(ts AS DATE) FROM
            (SELECT {BASE_COLS} FROM range({start}, {start + 200}))""")
    spark.sql(f"DELETE FROM {dtab(n)} WHERE category = 'red' AND id < 100")  # copy-on-write
    record("delta", n, dpath(n), stats(spark, dtab(n)),
           features=["partitioned (string, date)", "copy-on-write delete"])


def delta_dv(spark):
    n = "dv"
    delta_create(spark, n, BASE_DDL, props="'delta.enableDeletionVectors'='true'")
    delta_append(spark, n, 0, 1000, parts=2)
    spark.sql(f"DELETE FROM {dtab(n)} WHERE id % 5 = 0")
    spark.sql(f"DELETE FROM {dtab(n)} WHERE id % 3 = 0")  # second DV on same files
    delta_update(spark, n, "id % 50 = 1", {"name": "'updated'"})
    record("delta", n, dpath(n), stats(spark, dtab(n)),
           features=["deletion vectors", "DV updated twice", "update with DV"])


def delta_colmap_id(spark):
    n = "colmap_id"
    delta_create(spark, n, BASE_DDL,
                 props="'delta.columnMapping.mode'='id', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5'")
    delta_append(spark, n, 0, 200)
    record("delta", n, dpath(n), stats(spark, dtab(n)), features=["column mapping id mode"])


def delta_colmap_name(spark):
    n = "colmap_name"
    delta_create(spark, n, BASE_DDL,
                 props="'delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5'")
    delta_append(spark, n, 0, 200)
    spark.sql(f"ALTER TABLE {dtab(n)} RENAME COLUMN name TO full_name")
    spark.sql(f"ALTER TABLE {dtab(n)} DROP COLUMN amount")
    spark.sql(f"""INSERT INTO {dtab(n)} (id, full_name, category, ts)
        SELECT id, concat('fn_', id), 'white', timestamp_seconds(1704067200 + id) FROM range(200, 250)""")
    cols = [f.name for f in spark.table(dtab(n)).schema.fields]
    record("delta", n, dpath(n), stats(spark, dtab(n)),
           features=["column mapping name mode", "rename column", "drop column"], final_columns=cols)


def delta_checkpoint(spark):
    n = "checkpoint"
    delta_create(spark, n, BASE_DDL, props="'delta.checkpointInterval'='10'")
    for k in range(24):
        if k % 6 == 5:
            spark.sql(f"DELETE FROM {dtab(n)} WHERE id % 17 = {k % 17}")
        else:
            delta_append(spark, n, k * 20, k * 20 + 20)
    log = os.path.join(dpath(n), "_delta_log")
    cps = sorted(os.path.basename(p) for p in glob.glob(os.path.join(log, "*.checkpoint*.parquet")))
    record("delta", n, dpath(n), stats(spark, dtab(n)),
           features=["checkpoints every 10 commits", "25 commits", "_last_checkpoint"], checkpoints=cps)


def delta_checkpoint_v2(spark):
    n = "checkpoint_v2"
    delta_create(spark, n, BASE_DDL,
                 props="'delta.checkpointPolicy'='v2', 'delta.checkpointInterval'='5', "
                       "'delta.enableDeletionVectors'='true'")
    for k in range(12):
        delta_append(spark, n, k * 20, k * 20 + 20)
    spark.sql(f"DELETE FROM {dtab(n)} WHERE id % 7 = 0")
    log = os.path.join(dpath(n), "_delta_log")
    cps = sorted(os.path.relpath(p, log) for p in glob.glob(os.path.join(log, "**", "*checkpoint*"), recursive=True))
    record("delta", n, dpath(n), stats(spark, dtab(n)),
           features=["v2 checkpoints (checkpointPolicy=v2)", "deletion vectors"], checkpoints=cps)


def delta_schema_evolution(spark):
    n = "schema_evolution"
    delta_create(spark, n, "id BIGINT, name STRING, small SMALLINT")
    spark.sql(f"INSERT INTO {dtab(n)} SELECT id, concat('n', id), CAST(id AS SMALLINT) FROM range(0, 100)")
    spark.sql(f"ALTER TABLE {dtab(n)} ADD COLUMNS (extra STRING, nested STRUCT<a: INT, b: STRING>)")
    spark.sql(f"""INSERT INTO {dtab(n)} SELECT id, concat('n', id), CAST(id AS SMALLINT), concat('x', id),
        named_struct('a', CAST(id AS INT), 'b', 'bb') FROM range(100, 150)""")
    df = spark.range(150, 200).selectExpr(
        "id", "concat('n', id) AS name", "CAST(id AS SMALLINT) AS small", "'m' AS extra",
        "named_struct('a', CAST(id AS INT), 'b', 'bb', 'c', id * 2) AS nested", "id * 1.5 AS merged_col")
    df.write.format("delta").mode("append").option("mergeSchema", "true").save(dpath(n))
    feats = ["ADD COLUMNS", "add nested field via mergeSchema", "add top-level column via mergeSchema"]
    try:
        spark.sql(f"ALTER TABLE {dtab(n)} SET TBLPROPERTIES ('delta.enableTypeWidening'='true')")
        # Delta 3.3 widens byte/short/int upwards but not int->long (that is Delta 4.0).
        spark.sql(f"ALTER TABLE {dtab(n)} ALTER COLUMN small TYPE INT")
        spark.sql(f"INSERT INTO {dtab(n)} (id, name, small) VALUES (200, 'wide', 99999)")
        feats.append("type widening smallint->int (typeWidening-preview)")
    except Exception as e:  # noqa: BLE001
        feats.append(f"type widening unavailable: {str(e).splitlines()[0][:120]}")
    cols = [f.name for f in spark.table(dtab(n)).schema.fields]
    record("delta", n, dpath(n), stats(spark, dtab(n)), features=feats, final_columns=cols)


DELTA = [delta_simple, delta_partitioned, delta_dv, delta_colmap_id, delta_colmap_name,
         delta_checkpoint, delta_checkpoint_v2, delta_schema_evolution]

# --------------------------------------------------------------------------- hive


def hive_partitioned(spark):
    n = "partitioned"
    p = os.path.join(ROOT, "hive", n)
    df = base_df(spark, 0, 400).selectExpr("id", "name", "amount", "ts",
                                           "category AS region", "CAST(ts AS DATE) AS dt")
    df.write.mode("overwrite").partitionBy("region", "dt").parquet(p)
    for f in glob.glob(os.path.join(p, "**", "_SUCCESS"), recursive=True) + glob.glob(
            os.path.join(p, "**", ".*.crc"), recursive=True):
        os.remove(f)
    partitions = {"flavor": "hive", "fields": [{"name": "region", "type": "string"},
                                               {"name": "dt", "type": "date"}]}
    st = stats(spark, f"parquet.`{p}`")
    record("hive", n, p, st, features=["hive-style partitions (string, date)"], partitions=partitions)


HIVE = [hive_partitioned]

# --------------------------------------------------------------------------- hudi
# Hudi tables for dlm-source-hudi (stream W2-hudi). Each records, besides row_count/id_sum,
# `live_base_files` (Spark's view of the latest file slices), `table_version`, `table_type` and
# `expect` (what the migrator should do: migrate or refuse).


def hpath(name: str) -> str:
    return os.path.join(ROOT, "hudi", name)


def hudi_opts(name: str, table_type: str = "COPY_ON_WRITE", partition: str | None = None,
              version: int | None = None, **extra) -> dict:
    o = {
        "hoodie.table.name": name,
        "hoodie.datasource.write.table.type": table_type,
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.precombine.field": "ts",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        # One file group per partition per insert, no bin-packing into old files: keeps
        # file slices (and the writer schema of each base file) easy to reason about.
        "hoodie.parquet.small.file.limit": "0",
        "hoodie.upsert.shuffle.parallelism": "1",
        "hoodie.insert.shuffle.parallelism": "1",
        "hoodie.metadata.enable": "false",
        "hoodie.clean.automatic": "false",
        "hoodie.archive.automatic": "false",
    }
    if partition:
        o["hoodie.datasource.write.partitionpath.field"] = partition
        o["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.SimpleKeyGenerator"
    else:
        o["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    if version:
        o["hoodie.write.table.version"] = str(version)
    o.update({k: str(v) for k, v in extra.items()})
    return o


def hudi_write(df, path: str, opts: dict, op: str, mode: str = "append") -> None:
    df.write.format("hudi").options(**opts).option("hoodie.datasource.write.operation", op).mode(mode).save(path)


def hudi_props(path: str) -> dict:
    out = {}
    for line in open(os.path.join(path, ".hoodie", "hoodie.properties")):
        if "=" in line and not line.startswith("#"):
            k, v = line.rstrip("\n").split("=", 1)
            out[k] = v
    return out


def hudi_record(spark, name: str, features: list[str], expect: str, **extra) -> None:
    p = hpath(name)
    st = stats_snapshot(spark, p)
    files = spark.read.format("hudi").load(p).select("_hoodie_file_name").distinct().collect()
    props = hudi_props(p)
    record("hudi", name, p, st, features=features, expect=expect,
           table_version=int(props.get("hoodie.table.version", "0")),
           table_type=props.get("hoodie.table.type"),
           live_base_files=sorted(r[0] for r in files), hudi_python=hudi_python(p), **extra)


def hudi_python(p: str) -> dict:
    """What hudi-rs itself (the `hudi` Python package) sees: file slices and snapshot rows."""
    try:
        from hudi import HudiTableBuilder

        t = HudiTableBuilder.from_base_uri(p).build()
        fs = t.get_file_slices()
        read = getattr(t, "read_snapshot", None) or t.read
        return {"file_slices": len(fs), "with_logs": sum(1 for s in fs if s.has_log_files()),
                "rows": sum(b.num_rows for b in read())}
    except Exception as e:  # noqa: BLE001
        return {"error": str(e).splitlines()[0]}


def stats_snapshot(spark, p: str) -> dict:
    row = spark.read.format("hudi").load(p).selectExpr("count(*) AS c", "sum(id) AS s").collect()[0]
    return {"row_count": int(row["c"]), "id_sum": int(row["s"]) if row["s"] is not None else None}


def hudi_cow_v8_partitioned(spark):
    n = "cow_v8_partitioned"
    o = hudi_opts(n, partition="category", version=8)
    hudi_write(base_df(spark, 0, 100), hpath(n), o, "insert", mode="overwrite")
    hudi_write(base_df(spark, 100, 160), hpath(n), o, "insert")
    upd = base_df(spark, 0, 20).selectExpr("id", "concat(name, '_v2') AS name", "category",
                                           "amount", "ts + INTERVAL 1 DAY AS ts")
    hudi_write(upd, hpath(n), o, "upsert")
    hudi_record(spark, n, ["COW", "table version 8", "hive-style partitions (string)",
                           "upsert rewrites base files"], "migrate")


def hudi_cow_v9_nested(spark):
    n = "cow_v9_nested"
    o = hudi_opts(n)
    df = base_df(spark, 0, 50).selectExpr(
        "id", "name", "amount", "ts", "CAST(ts AS DATE) AS dt",
        "named_struct('a', id, 'b', name) AS st", "array(id, id + 1) AS arr",
        "map(name, amount) AS mp")
    hudi_write(df, hpath(n), o, "insert", mode="overwrite")
    hudi_record(spark, n, ["COW", "table version 9", "struct/list/map", "date, decimal, timestamp"],
                "migrate")


def hudi_mor_logs(spark):
    n = "mor_logs"
    o = hudi_opts(n, table_type="MERGE_ON_READ", partition="category",
                  **{"hoodie.compact.inline": "false"})
    hudi_write(base_df(spark, 0, 80), hpath(n), o, "insert", mode="overwrite")
    upd = base_df(spark, 0, 10).selectExpr("id", "concat(name, '_v2') AS name", "category", "amount", "ts")
    hudi_write(upd, hpath(n), o, "upsert")
    hudi_record(spark, n, ["MOR", "log files after upsert"], "refuse")


def hudi_mor_compacted(spark):
    n = "mor_compacted"
    o = hudi_opts(n, table_type="MERGE_ON_READ",
                  **{"hoodie.compact.inline": "true", "hoodie.compact.inline.max.delta.commits": "2"})
    hudi_write(base_df(spark, 0, 80), hpath(n), o, "insert", mode="overwrite")
    upd = base_df(spark, 0, 10).selectExpr("id", "concat(name, '_v2') AS name", "category", "amount", "ts")
    # The second delta commit triggers an inline compaction: every file slice ends log-free.
    hudi_write(upd, hpath(n), o, "upsert")
    hudi_record(spark, n, ["MOR", "inline compaction, no log files in the latest slices"], "migrate")


def hudi_schema_rename(spark):
    n = "schema_rename"
    p = hpath(n)
    spark.sql(f"DROP TABLE IF EXISTS {n}")
    spark.sql("SET hoodie.schema.on.read.enable=true")
    # A rename is a drop + add to Hudi's writer-side schema check.
    spark.sql("SET hoodie.datasource.write.schema.allow.auto.evolution.column.drop=true")
    spark.sql(
        f"CREATE TABLE {n} (id BIGINT, name STRING, amount DECIMAL(12,2), ts TIMESTAMP) USING hudi "
        f"LOCATION '{p}' TBLPROPERTIES (type='cow', primaryKey='id', preCombineField='ts', "
        f"'hoodie.parquet.small.file.limit'='0', 'hoodie.metadata.enable'='false', "
        f"'hoodie.schema.on.read.enable'='true', "
        f"'hoodie.datasource.write.schema.allow.auto.evolution.column.drop'='true')")
    spark.sql(f"INSERT INTO {n} SELECT id, name, amount, ts FROM ({base_df_sql(0, 30)})")
    spark.sql(f"ALTER TABLE {n} RENAME COLUMN name TO full_name")
    spark.sql(f"ALTER TABLE {n} ADD COLUMNS (note STRING)")
    spark.sql(f"INSERT INTO {n} SELECT id, name, amount, ts, 'new' FROM ({base_df_sql(30, 50)})")
    st = stats_snapshot(spark, p)
    names = spark.sql(f"SELECT count(full_name) AS c FROM {n}").collect()[0]["c"]
    files = spark.read.format("hudi").load(p).select("_hoodie_file_name").distinct().collect()
    props = hudi_props(p)
    record("hudi", n, p, st, features=["COW", ".hoodie/.schema", "rename name -> full_name", "add column"],
           expect="migrate", table_version=int(props.get("hoodie.table.version", "0")),
           table_type=props.get("hoodie.table.type"), non_null_full_name=int(names),
           live_base_files=sorted(r[0] for r in files), hudi_python=hudi_python(p))
    spark.sql(f"DROP TABLE IF EXISTS {n}")


def base_df_sql(start: int, end: int) -> str:
    cols = ", ".join(c.strip() for c in BASE_COLS.split(",\n"))
    return f"SELECT {cols} FROM range({start}, {end})"


HUDI = [hudi_cow_v8_partitioned, hudi_cow_v9_nested, hudi_mor_logs, hudi_mor_compacted, hudi_schema_rename]

# --------------------------------------------------------------------------- main


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", default="iceberg,delta,hive")
    ap.add_argument("--tables", default="", help="comma list of table names to (re)build")
    ap.add_argument("--clean", action="store_true", help="remove DLM_FIXTURES first")
    ap.add_argument("--hudi", action="store_true", help="also build the Hudi tables (hudi/)")
    args = ap.parse_args()
    if args.clean and os.path.exists(ROOT):
        shutil.rmtree(ROOT)
    os.makedirs(ROOT, exist_ok=True)
    only = set(filter(None, args.only.split(",")))
    if args.hudi:
        only.add("hudi")
    wanted = set(filter(None, args.tables.split(",")))
    if "hudi" in only and only != {"hudi"}:
        # Hudi needs its own SparkSession: build the other formats here, Hudi in a child.
        import subprocess
        rest = ",".join(sorted(only - {"hudi"}))
        cmd = [sys.executable, os.path.abspath(__file__), "--only", rest]
        if args.tables:
            cmd += ["--tables", args.tables]
        rc = subprocess.call(cmd)
        cmd = [sys.executable, os.path.abspath(__file__), "--only", "hudi"]
        if args.tables:
            cmd += ["--tables", args.tables]
        return subprocess.call(cmd) or rc
    hudi_only = only == {"hudi"}
    spark = make_hudi_spark() if hudi_only else make_spark()
    groups = [("iceberg", ICEBERG, "ice_"), ("delta", DELTA, "delta_"), ("hive", HIVE, "hive_"),
              ("hudi", HUDI, "hudi_")]
    for fmt, fns, prefix in groups:
        if fmt not in only:
            continue
        for fn in fns:
            name = fn.__name__[len(prefix):]
            if wanted and name not in wanted:
                continue
            path = os.path.join(ROOT, fmt, name)
            if os.path.exists(path):
                shutil.rmtree(path)
            if fmt == "iceberg" and name == "name_mapped":
                shutil.rmtree(os.path.join(ROOT, "iceberg", "_name_mapped_src"), ignore_errors=True)
            print(f"[{fmt}] {name}", flush=True)
            try:
                fn(spark)
            except Exception:  # noqa: BLE001
                FAILURES.append(f"{fmt}/{name}")
                traceback.print_exc()
    # Merge into an existing index so partial reruns keep other entries.
    idx_path = os.path.join(ROOT, "fixtures.json")
    old = json.load(open(idx_path))["tables"] if os.path.exists(idx_path) else []
    done = {e["relative_path"] for e in INDEX}
    tables = [e for e in old if e["relative_path"] not in done and os.path.exists(
        os.path.join(ROOT, e["relative_path"]))] + INDEX
    tables.sort(key=lambda e: e["relative_path"])
    with open(idx_path, "w") as f:
        json.dump({
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "generator": "scripts/fixtures/make_spark_fixtures.py",
            "spark_version": spark.version,
            "iceberg_version": ICEBERG_VERSION,
            "delta_version": DELTA_VERSION,
            "hudi_version": HUDI_VERSION,
            "root_at_generation": ROOT,
            "tables": tables,
        }, f, indent=2, default=str)
    spark.stop()
    if FAILURES:
        print("FAILED: " + ", ".join(FAILURES), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
