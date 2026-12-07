# Databricks notebook source
# MAGIC %md
# MAGIC # Run pipeline â claims, discovery to gold
# MAGIC One run covers five stages and three DQ gates:
# MAGIC
# MAGIC ```
# MAGIC   discovery â bronze â [DQ bronze] â silver â [DQ silver] â gold â [DQ gold]
# MAGIC ```
# MAGIC Every stage is metadata-driven: change `object_id` and the same code walks another object's
# MAGIC path. Every gate is the same generic rule library, scoped by `dq_layer`.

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

for _n, _d in (("object_id", "CLAIMS"), ("mode", "apply"), ("fail_on_critical", "true")):
    dbutils.widgets.text(_n, _d)

OBJECT = dbutils.widgets.get("object_id").strip().upper()
MODE = dbutils.widgets.get("mode").strip().lower()
FAIL_ON_CRITICAL = dbutils.widgets.get("fail_on_critical").strip()
RUN_ID = rid("PIPERUN")

cfg = source_context(OBJECT)
bronze_t = cfg["target_fqn"]
silver_t = f"{SLV}.{cfg['target_table']}"
gold_t = f"{GLD}.fact_claim"

print(f"pipeline_run_id {RUN_ID} Â· {OBJECT} Â· mode {MODE}")
print(f"  {bronze_t} â {silver_t} â {gold_t}")
audit_run_open(RUN_ID, "PL_CLAIMS_E2E", "DEV", "manual")

# COMMAND ----------

STEPS = []

def _dq(layer, table):
    def _run():
        summary, score = run_layer(spark.table(table), layer, OBJECT, RUN_ID, table, MODE,
                                   fail_on_critical=(FAIL_ON_CRITICAL.lower() in ("true", "1", "yes")),
                                   quarantine_fqn=f"{QRN}.{layer.lower()}_{table.split('.')[-1]}")
        return summary["verdict"]
    return _run

def _stage(path):
    def _run():
        return dbutils.notebook.run(path, 2400, {"object_id": OBJECT, "pipeline_run_id": RUN_ID, "mode": MODE})
    return _run

def _steps():
    s = [("01 discovery", _stage("./01_source_discovery")),
         ("02 bronze", _stage("./02_bronze_ingestion"))]
    if MODE == "apply":
        s += [("DQ bronze", _dq("BRONZE", bronze_t)),
              ("03 silver", _stage("./03_silver_transformation")),
              ("DQ silver", _dq("SILVER", silver_t)),
              ("05 gold", _stage("./05_gold_dataproduct")),
              ("DQ gold", _dq("GOLD", gold_t))]
    return s

results, status = [], "SUCCESS"
for label, fn in _steps():
    try:
        detail = fn() or ""
        results.append((label, "SUCCESS", str(detail)))
        print(f"[OK]   {label}  {detail}")
    except Exception as e:
        results.append((label, "FAILED", str(e)[:300]))
        audit_error(RUN_ID, label, OBJECT, e)
        status = "FAILED"
        print(f"[FAIL] {label}: {str(e)[:300]}")
        break

# COMMAND ----------

bronze_n = spark.table(bronze_t).count() if spark.catalog.tableExists(bronze_t) else 0
silver_n = spark.table(silver_t).count() if spark.catalog.tableExists(silver_t) else 0
gold_n = spark.table(gold_t).count() if spark.catalog.tableExists(gold_t) else 0

audit_run_close(RUN_ID, status, bronze_n, gold_n)

display(spark.createDataFrame(results, "stage string, status string, detail string"))

print(f"bronze {bronze_n:,} Â· silver {silver_n:,} Â· gold {gold_n:,}")

score = spark.sql(f"""
    SELECT e.dq_rule_id, m.dq_layer, m.rule_type, e.total_records, e.failed_records,
           e.failure_percentage, e.execution_status
    FROM {CTL}.ctl_dq_rule_execution e
    JOIN {CTL}.ctl_dq_rule_master m USING (dq_rule_id)
    WHERE e.pipeline_run_id = '{RUN_ID}'
    ORDER BY m.dq_layer, e.dq_rule_id""")
display(score)

if status == "FAILED":
    raise RuntimeError(f"pipeline {RUN_ID} failed â see {AUD}.audit_pipeline_error")
print(f"pipeline {RUN_ID} completed")
