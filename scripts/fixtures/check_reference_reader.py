#!/usr/bin/env python3
"""Run scripts/reference_reader.py over every fixture in $DLM_FIXTURES/fixtures.json, compare the
row count and sum(id) with what Spark recorded, and write $DLM_FIXTURES/reference_reader.json.

  /opt/dlm-venv/bin/python scripts/fixtures/check_reference_reader.py
"""

import json
import os
import subprocess
import sys
import tempfile

import pyarrow.compute as pc
import pyarrow.parquet as pq

ROOT = os.path.abspath(os.environ.get("DLM_FIXTURES", "/tmp/dlm-fixtures"))
READER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "reference_reader.py")


def main() -> int:
    index = json.load(open(os.path.join(ROOT, "fixtures.json")))["tables"]
    results = []
    with tempfile.TemporaryDirectory() as tmp:
        for t in index:
            loc = os.path.join(ROOT, t["relative_path"])
            out = os.path.join(tmp, t["relative_path"].replace("/", "-") + ".parquet")
            cmd = [sys.executable, "-I", READER, "--format", t["format"], "--location", loc, "--out", out]
            if t["format"] == "hive":
                cmd += ["--partitions", json.dumps(t["partitions"])]
            p = subprocess.run(cmd, capture_output=True, text=True)
            r = {"table": t["relative_path"], "exit": p.returncode, "expected_rows": t["row_count"]}
            if p.returncode == 0:
                tbl = pq.read_table(out)
                r["rows"] = tbl.num_rows
                r["id_sum"] = pc.sum(tbl["id"]).as_py() if "id" in tbl.column_names else None
                r["status"] = "ok" if (r["rows"], r["id_sum"]) == (t["row_count"], t["id_sum"]) else "MISMATCH"
            else:
                r["status"] = "unsupported" if p.returncode == 2 else "error"
                r["message"] = p.stderr.strip().splitlines()[-1][:300] if p.stderr.strip() else ""
            print(f"{r['table']:34s} {r['status']:12s} {r.get('rows', '-')}/{r['expected_rows']} {r.get('message', '')}")
            results.append(r)
    with open(os.path.join(ROOT, "reference_reader.json"), "w") as f:
        json.dump(results, f, indent=2)
    return 0 if all(r["status"] in ("ok", "unsupported") for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
