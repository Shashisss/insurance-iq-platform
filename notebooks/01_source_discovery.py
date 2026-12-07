# Databricks notebook source
# MAGIC %md
# MAGIC # 01 ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ· Source discovery
# MAGIC Profiles the registered source object and appends column-level events to
# MAGIC `control.ctl_source_schema_history` ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ append-only, never rewritten, so the table is a real
# MAGIC history rather than a snapshot.
# MAGIC
# MAGIC Additions are adopted: a new column gets a mapping row (so it flows to silver) and an
# MAGIC `UNCLASSIFIED` classification. Removals, retypes and suspected renames are **recorded and
# MAGIC reported, never repaired** ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ those need a human.

# COMMAND ----------

import sys
_SRC = "/Workspace/src/pipeline/src"
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)
for _m in [m for m in sys.modules if m.split(".")[0] in
           ("common", "metadata", "ingestion", "transformation", "quality", "audit", "gold")]:
    sys.modules.pop(_m, None)
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
from common.config import *
from common.identifiers import *
from metadata.reader import *
from metadata import drift
from ingestion.writers import *
from audit.writer import *

# COMMAND ----------

import json

for _n, _d in (("object_id", "CLAIMS"), ("pipeline_run_id", ""), ("mode", "apply")):
    dbutils.widgets.text(_n, _d)

OBJECT = dbutils.widgets.get("object_id").strip().upper()
RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or rid("RUN")
MODE = dbutils.widgets.get("mode").strip().lower()
assert MODE in ("preview", "apply")

cfg = source_context(OBJECT)
started = now()
TRUST = (cfg["source"].get("trust_level") or "UNVERIFIED").upper()
# a trusted producer's additions are carried automatically to silver;
# an unverified source stops at bronze until someone maps the column
AUTO_MAP = AUTO_MAP_NEW_COLUMNS and TRUST == "TRUSTED"
print(f"object      : {OBJECT}")
print(f"source      : {cfg.get('source_fqn') or cfg['source_path']}")
print(f"target      : {cfg['target_fqn']}")
print(f"mode        : {MODE}")
print(f"source trust: {TRUST}")

# COMMAND ----------

KIND = (cfg.get("source_kind") or "FILE").upper()
print(f"reading {cfg['source_fqn'] if KIND == 'TABLE' else cfg['source_path']}  ({KIND})")
try:
    if KIND == "TABLE":
        profiled = spark.table(cfg["source_fqn"])
    else:
        profiled = (spark.read.option("header", True).option("inferSchema", True)
                         .option("mode", "FAILFAST").csv(cfg["source_path"]))
    _probe = profiled.limit(1).count()
except Exception as _e:
    raise FileNotFoundError(f"cannot read source for {OBJECT}: {type(_e).__name__}: {str(_e)[:200]}")

fields = [f for f in profiled.schema.fields
          if not (KIND == "TABLE" and f.name.startswith("_"))]
print(f"columns: {len(fields)}  rows sampled: {profiled.count():,}")
for f in fields:
    print(f"  {f.name:<20} {f.dataType.simpleString()}")

# COMMAND ----------

# ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ what changed since we last looked ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
known_before = drift.current_schema(spark, OBJECT)
initial_load = len(known_before) == 0
events, rename_pairs = drift.diff(spark, OBJECT, fields)
print(drift.summarise(events, rename_pairs))

# COMMAND ----------

# ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ append the events (never delete: this table is the memory) ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
def _status(e):
    if e["event"] == "ADD":
        return "APPROVED" if AUTO_MAP_NEW_COLUMNS else "PENDING"
    return "PENDING"          # DROP / TYPE_CHANGE / RENAME_SUSPECT need a human


if MODE == "apply" and events:
    ts = now()          # one timestamp for the batch, so the first load is identifiable
    rows = [(rid("SCH"), OBJECT, e["column"], e["previous"], e["current"],
             e["event"], ts, _status(e), initial_load) for e in events]
    (spark.createDataFrame(rows,
        "schema_event_id string, object_id string, column_name string, previous_data_type string, "
        "current_data_type string, event_type string, detected_at timestamp, approval_status string, "
        "is_initial_load boolean")
     .write.mode("append").saveAsTable(f"{CTL}.ctl_source_schema_history"))

# COMMAND ----------

# ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ adopt additions: a mapping so it flows, a classification so it is not trusted ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
new_columns = [e for e in events if e["event"] in ("ADD", "RENAME_SUSPECT") and e["previous"] is None]

mapped = set()
mapped = {r["source_column"] for r in
          spark.table(f"{CTL}.ctl_column_mapping").filter(F.col("object_id") == OBJECT)
               .select("source_column").collect()}

to_map = [e for e in new_columns if e["column"] not in mapped]
if MODE == "apply" and to_map and AUTO_MAP:
    mrows = [(f"MAP_{OBJECT}_{i:03d}", OBJECT, e["column"], e["column"], e["current"], e["current"],
              "DIRECT", None, True, True)
             for i, e in enumerate(to_map, len(mapped) + 1)]
    (spark.createDataFrame(mrows,
        "mapping_id string, object_id string, source_column string, target_column string, "
        "source_datatype string, target_datatype string, transformation_type string, "
        "transformation_expression string, nullable_flag boolean, active_flag boolean")
     .write.mode("append").saveAsTable(f"{CTL}.ctl_column_mapping"))

# classification: every new column gets a row - first load included, so nothing is invisible
classified = set()
classified = {r["column_name"] for r in
              spark.table("insurance.governance.ctl_data_classification")
                   .filter(F.col("object_id") == OBJECT).select("column_name").collect()}

to_classify = [e for e in new_columns if e["column"] not in classified]
if MODE == "apply" and to_classify:
    crows = [(OBJECT, e["column"], NEW_COLUMN_CLASSIFICATION, False, False, None, None, "PENDING")
             for e in to_classify]
    (spark.createDataFrame(crows,
        "object_id string, column_name string, classification string, contains_pii boolean, "
        "contains_phi boolean, masking_policy string, retention_period_days int, approval_status string")
     .write.mode("append").saveAsTable("insurance.governance.ctl_data_classification"))

print(f"new columns: {len(new_columns)} ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ· mappings added: {len(to_map) if MODE == 'apply' else 0} "
      f"ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ· classified {NEW_COLUMN_CLASSIFICATION}: {len(to_classify) if MODE == 'apply' else 0}")

# COMMAND ----------

counts = {"trust": TRUST, "added": sum(1 for e in events if e["event"] == "ADD"),
          "dropped": sum(1 for e in events if e["event"] == "DROP"),
          "retyped": sum(1 for e in events if e["event"] == "TYPE_CHANGE"),
          "renames": len(rename_pairs),
          "initial_load": initial_load,
          "mapped": len(to_map) if MODE == "apply" else 0,
          "classified": len(to_classify) if MODE == "apply" else 0}

if MODE == "apply":
    audit_task(RUN_ID, "01_source_discovery", OBJECT, "SUCCESS", started)
print(json.dumps(counts))
dbutils.notebook.exit(json.dumps(counts))
