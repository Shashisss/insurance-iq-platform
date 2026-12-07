# Databricks notebook source
# MAGIC %md
# MAGIC # 00b Â· Open run
# MAGIC First task of the job. Writes the `RUNNING` row into `insurance.audit.audit_pipeline_run`
# MAGIC so every downstream stage â and every DQ rule â correlates to one run.
# MAGIC
# MAGIC Idempotent: an existing row for the same `pipeline_run_id` is removed first.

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

# COMMAND ----------

for _n, _d in (("pipeline_run_id", ""), ("pipeline_id", "PL_CLAIMS_E2E"),
               ("environment", "DEV"), ("triggered_by", "job")):
    dbutils.widgets.text(_n, _d)

RUN_ID = dbutils.widgets.get("pipeline_run_id").strip()
PIPELINE_ID = dbutils.widgets.get("pipeline_id").strip()
ENVIRONMENT = dbutils.widgets.get("environment").strip()
TRIGGERED_BY = dbutils.widgets.get("triggered_by").strip()

if not RUN_ID:
    raise ValueError("pipeline_run_id is required")

spark.sql(f"DELETE FROM {AUD}.audit_pipeline_run WHERE pipeline_run_id = '{RUN_ID}'")
audit_run_open(RUN_ID, PIPELINE_ID, ENVIRONMENT, TRIGGERED_BY)

print(f"run opened : {RUN_ID}")
print(f"pipeline   : {PIPELINE_ID}")
print(f"environment: {ENVIRONMENT}")

# COMMAND ----------

spark.table(f"{AUD}.audit_pipeline_run") \
     .filter(F.col("pipeline_run_id") == RUN_ID) \
     .select("pipeline_run_id", "pipeline_id", "environment", "status", "started_at") \
     .display()
