# Databricks notebook source
# MAGIC %md
# MAGIC # bootstrap sources
# MAGIC Lists the landing zone and registers any top-level CSV that has no row in
# MAGIC `control.ctl_source_object`. It does **not** create mappings â discovery does that, one path only.
# MAGIC
# MAGIC Returns the list of active object ids as JSON, so a `for_each_task` can fan out over them.
# MAGIC
# MAGIC | rule | why |
# MAGIC |---|---|
# MAGIC | only files, not directories | a directory is either a dataset folder already registered, or part of one |
# MAGIC | only `*.csv`, skip `_` / `.` prefixed | `_SUCCESS`, `.crc`, hidden files are not data |
# MAGIC | target table = file stem, sanitised | `policies_snapshot.csv` â `policy_snapshot` is a rename, so stem it unless a row exists |
# MAGIC | active only when the source is `TRUSTED` | an unverified feed is registered, then waits |

# COMMAND ----------

dbutils.widgets.text("source_id", "SRC_INSURANCE_POC")
dbutils.widgets.text("subpath", "landing")
dbutils.widgets.text("mode", "apply")

SOURCE_ID = dbutils.widgets.get("source_id").strip()
SUBPATH = dbutils.widgets.get("subpath").strip().strip("/")
MODE = dbutils.widgets.get("mode").strip().lower()

import json
import re

from pyspark.sql import functions as F

# COMMAND ----------

src = (spark.table("insurance.control.ctl_source_system")
            .filter(F.col("source_id") == SOURCE_ID).collect())
if len(src) != 1:
    raise ValueError(f"source system {SOURCE_ID!r} not found")
SRC = src[0]
TRUST = (SRC["trust_level"] or "UNVERIFIED").upper()
ROOT = f"/Volumes/{SRC['storage_account']}/{SRC['container_name']}"
print(f"source {SOURCE_ID} Â· trust {TRUST} Â· root {ROOT}")


def sanitise(name):
    s = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    return s[:60]


def to_table(stem):
    return sanitise(stem)

# COMMAND ----------

listing = dbutils.fs.ls(f"{ROOT}/{SUBPATH}")
candidates = []
for f in listing:
    name = f.name.rstrip("/")
    is_dir = f.isDir() if hasattr(f, "isDir") else str(f.path).endswith("/")
    if is_dir:
        continue
    if not name.lower().endswith(".csv") or name.startswith(("_", ".")):
        continue
    rel = f"{SUBPATH}/{name}"
    candidates.append({"file": name, "rel": rel, "stem": name[:-4]})

known = {r["source_object"] for r in
         spark.table("insurance.control.ctl_source_object")
              .filter(F.col("source_id") == SOURCE_ID)
              .select("source_object").collect()}

new = [c for c in candidates if c["rel"] not in known]
print(f"files: {len(candidates)} Â· already registered: {len(candidates) - len(new)} Â· new: {len(new)}")

# COMMAND ----------

added = []
if MODE == "apply" and new:
    rows = []
    for c in new:
        table = to_table(c["stem"])
        object_id = re.sub(r"[^A-Z0-9_]+", "_", c["stem"].upper()).strip("_")[:48]
        rows.append((object_id, SOURCE_ID, SUBPATH, c["rel"], "insurance", "bronze", table,
                     "FULL", ["policy_id"] if "polic" in table else [], "CSV",
                     TRUST == "TRUSTED", 9, "auto-ingest"))
    (spark.createDataFrame(rows,
        "object_id string, source_id string, source_schema string, source_object string, "
        "target_catalog string, target_schema string, target_table string, ingestion_type string, "
        "primary_key_columns array<string>, file_format string, active_flag boolean, load_priority int, managed_by_job string")
     .write.mode("append").saveAsTable("insurance.control.ctl_source_object"))
    added = [r[0] for r in rows]
    print(f"registered: {added}")

# COMMAND ----------

active = [r["object_id"] for r in
          spark.table("insurance.control.ctl_source_object")
               .filter((F.col("source_id") == SOURCE_ID) & (F.col("active_flag") == True)
                       & (F.col("managed_by_job") == "auto-ingest"))
               .orderBy("object_id").select("object_id").collect()]

print(f"active objects: {active}")

# the for_each_task downstream reads this value; the exit payload is for humans
dbutils.jobs.taskValues.set(key="objects", value=active)
dbutils.notebook.exit(json.dumps(active))
