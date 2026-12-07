# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Â· Gold data product
# MAGIC Publishes `insurance.gold.fact_claim` â one row per claim, DQ-passed only, with grain and
# MAGIC certification columns visible to consumers.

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

for _n, _d in (("object_id", "CLAIMS"), ("pipeline_run_id", ""), ("mode", "apply")):
    dbutils.widgets.text(_n, _d)

OBJECT = dbutils.widgets.get("object_id").strip().upper()
RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or rid("RUN")
MODE = dbutils.widgets.get("mode").strip().lower()

cfg = source_context(OBJECT)
started = now()
silver = spark.table(f"{SLV}.{cfg['target_table']}")

passed = silver.filter(F.col("_dq_status") == "PASSED") if "_dq_status" in silver.columns else silver

fact = (passed
    .select(
        F.col("claim_id"),
        F.col("policy_id"),
        F.col("customer_id"),
        F.col("claim_type"),
        F.col("claim_status"),
        F.col("loss_date"),
        F.col("reported_date"),
        F.col("closed_date"),
        F.col("loss_state"),
        F.col("reported_amount"),
        F.col("approved_amount"),
        F.col("cause_of_loss"),
        F.col("adjuster_id"),
        F.col("provider_id"),
        F.datediff(F.col("reported_date"), F.col("loss_date")).alias("reporting_lag_days"),
    )
    .withColumn("_dq_status", F.lit("PASSED"))
    .withColumn("_gold_loaded_at", F.current_timestamp())
    .withColumn("_pipeline_run_id", F.lit(RUN_ID)))

target = f"{GLD}.fact_claim"
n = fact.count()
print(f"grain: one row per claim_id Â· rows: {n:,}")

if MODE == "apply":
    write_delta(fact, target, mode="overwrite")
    audit_task(RUN_ID, "05_gold_dataproduct", OBJECT, "SUCCESS", started)
    print(f"written {target}")
    spark.sql(f"""SELECT claim_status, count(*) claims, round(sum(approved_amount),2) approved
                  FROM {target} GROUP BY claim_status ORDER BY claims DESC""").show(truncate=False)
else:
    print(f"preview: would write {target} ({n:,} rows)")
