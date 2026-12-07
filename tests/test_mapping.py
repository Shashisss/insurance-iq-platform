# Databricks notebook source
# MAGIC %md
# MAGIC # tests Â· silver mapping contract
# MAGIC The three behaviours Session 1 promises, asserted on synthetic frames â no pipeline run needed.
# MAGIC
# MAGIC 1. a mapped column missing from the source raises `SchemaMismatch` and **names it**
# MAGIC 2. a source column with no mapping is reported, not silently dropped
# MAGIC 3. a type change is coerced to the declared contract and reported
# MAGIC
# MAGIC Every row must say PASS.

# COMMAND ----------

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")
from transformation.mapping import build, describe, SchemaMismatch

checks = []


def check(name, actual, expected):
    ok = actual == expected
    checks.append((name, str(actual), str(expected), "PASS" if ok else "FAIL"))


def mapping(mid, src, tgt, dtype="string", kind="DIRECT", active=True):
    return {"mapping_id": mid, "object_id": "TEST", "source_column": src, "target_column": tgt,
            "source_datatype": dtype, "target_datatype": dtype, "transformation_type": kind,
            "transformation_expression": None, "nullable_flag": True, "active_flag": active}


# COMMAND ----------

# a small bronze-shaped frame: id, amount, note  (+ an unmapped "extra")
rows = [("C1", 10, "alpha", "x"), ("C2", 20, "beta", "y")]
bronze = spark.createDataFrame(rows, "id string, amount int, note string, extra string")

good = [mapping("M1", "id", "id"),
        mapping("M2", "amount", "amount", dtype="int"),
        mapping("M3", "note", "note")]

# COMMAND ----------

# 1 Â· a mapped column that is not in the source
broken = good + [mapping("M4", "policy_state", "policy_state")]
try:
    build(bronze, broken, "TESTOBJ")
    check("missing column raises", "no exception", "SchemaMismatch")
    msg = ""
except SchemaMismatch as exc:
    msg = str(exc)
    check("missing column raises", "SchemaMismatch", "SchemaMismatch")
check("error names the column", "policy_state" in msg, True)
check("error names the object", "TESTOBJ" in msg, True)
check("error says nothing written", "Nothing was written" in msg, True)

# COMMAND ----------

# 2 Â· an unmapped source column is reported
frame, rep = build(bronze, good, "TESTOBJ")
check("unmapped reported", rep["unmapped"], ["extra"])
check("unmapped not carried", "extra" in frame.columns, False)
check("mapped worked", rep["applied"], 3)
check("rows preserved", frame.count(), 2)
check("description mentions it", "extra" in describe(rep), True)

# COMMAND ----------

# 3 Â· type drift: metadata says string, source is int
drifted = [mapping("M1", "id", "id"),
           mapping("M2", "amount", "amount", dtype="string"),   # declared string, actual int
           mapping("M3", "note", "note")]
frame2, rep2 = build(bronze, drifted, "TESTOBJ")
coerced = [c["column"] for c in rep2["coerced"]]
check("drift detected", coerced, ["amount"])
check("declared type recorded", rep2["coerced"][0]["declared"], "string")
check("actual type recorded", rep2["coerced"][0]["actual"], "int")
check("values coerced to string", frame2.select("amount").dtypes[0][1], "string")
check("values survived the cast", frame2.filter("amount = '10'").count(), 1)
check("description mentions drift", "type drift" in describe(rep2), True)

# COMMAND ----------

# 4 Â· a constant mapping has no source column and must not be reported as missing
const = good + [mapping("M5", "", "ingest_source", kind="CONSTANT")]
_frame, rep3 = build(bronze, const, "TESTOBJ")
check("constant needs no source column", rep3["applied"], 4)

# COMMAND ----------

display(spark.createDataFrame(checks, "check string, actual string, expected string, verdict string"))
failed = [c for c in checks if c[3] == "FAIL"]
print(f"{len(checks) - len(failed)}/{len(checks)} passed")
assert not failed, f"failed: {[c[0] for c in failed]}"
