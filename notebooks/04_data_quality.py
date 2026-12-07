# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Â· Data quality gate
# MAGIC Runs the generic rule library against **one layer** â called for bronze, silver and gold by the
# MAGIC orchestrator. Writes one execution row per rule, quarantines rejects, stamps `_dq_status`, and
# MAGIC stops the pipeline on a CRITICAL breach.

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
from ingestion.writers import *
from audit.writer import *
from quality.rule_engine import *

# COMMAND ----------

import json

for _n, _d in (("object_id", "CLAIMS"), ("layer", "BRONZE"), ("table_name", "insurance.bronze.claim"),
               ("pipeline_run_id", ""), ("mode", "apply"), ("fail_on_critical", "true")):
    dbutils.widgets.text(_n, _d)

OBJECT = dbutils.widgets.get("object_id").strip().upper()
LAYER = dbutils.widgets.get("layer").strip().upper()
TABLE = dbutils.widgets.get("table_name").strip()
RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or rid("RUN")
MODE = dbutils.widgets.get("mode").strip().lower()
FAIL_ON_CRITICAL = dbutils.widgets.get("fail_on_critical").strip().lower() in ("true", "1", "yes")

if not TABLE:
    raise ValueError("table_name is required")

started = now()
print(f"layer {LAYER} Â· table {TABLE} Â· mode {MODE}")

df = spark.table(TABLE)
q_table = f"{QRN}.{LAYER.lower()}_{TABLE.split('.')[-1]}"

# task name carries the object so four gates are distinguishable in the audit
TASK = f"04_data_quality_{LAYER.lower()}_{OBJECT}"

try:
    summary, scorecard = run_layer(df, LAYER, OBJECT, RUN_ID, TABLE, MODE,
                                   fail_on_critical=FAIL_ON_CRITICAL, quarantine_fqn=q_table)
except Exception as exc:
    # enforced gate raised: record the failure, then let the task fail
    if MODE == "apply":
        audit_task(RUN_ID, TASK, OBJECT, "FAILED", started, error_code=type(exc).__name__)
        audit_error(RUN_ID, TASK, OBJECT, exc)
    raise

if MODE == "apply":
    # FAILED only when the breach actually stops the pipeline; otherwise WARNING
    if summary["verdict"] == "FAILED":
        status = "FAILED" if FAIL_ON_CRITICAL else "WARNING"
    else:
        status = "SUCCESS"
    audit_task(RUN_ID, TASK, OBJECT, status, started)

print(f"{LAYER} gate: {summary['verdict']} ({TASK})")
dbutils.notebook.exit(json.dumps({"layer": LAYER, "verdict": summary["verdict"],
                                  "total": summary["total"], "failed": summary["failed"]}))
