# Databricks notebook source
# MAGIC %md
# MAGIC # Claim 360
# MAGIC **The problem:** a claims book where nobody can answer "which claims need attention on Monday
# MAGIC morning, and where is our leakage?" Ã¢ÂÂ because the answer needs the claim, the policy, the
# MAGIC policyholder and the risk decision joined together.
# MAGIC
# MAGIC **The product:** one row per claim, with aging, severity, approval behaviour and loss-to-premium.
# MAGIC Built from bronze tables already landed Ã¢ÂÂ no new ingestion.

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

from pyspark.sql import Window

# COMMAND ----------

for _n, _d in (("pipeline_run_id", ""), ("mode", "apply")):
    dbutils.widgets.text(_n, _d)

RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or rid("RUN")
MODE = dbutils.widgets.get("mode").strip().lower()
started = now()
TARGET = f"{GLD}.claim_360"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Assemble

# COMMAND ----------

clm = spark.table("insurance.silver.claims")

pol = (spark.table("insurance.silver.policies")
       .select("policy_id",
               F.upper(F.trim("line_of_business")).alias("line_of_business"),
               "product_name",
               F.upper(F.trim("policy_status")).alias("policy_status"),
               F.upper(F.trim("state")).alias("policy_state"),
               F.col("premium_amount").alias("policy_written_premium"),
               "agent_id"))

cust = (spark.table("insurance.silver.customers")
        .withColumn("_rn", F.row_number().over(
            Window.partitionBy("customer_id").orderBy(F.col("created_at").desc_nulls_last())))
        .filter(F.col("_rn") == 1)
        .select("customer_id",
                F.trim(F.concat_ws(" ", F.col("first_name"), F.col("last_name"))).alias("claimant_name"),
                F.upper(F.trim("customer_type")).alias("customer_type")))

uw_win = Window.partitionBy("policy_id").orderBy(F.col("decision_date").desc_nulls_last())
uw = (spark.table("insurance.silver.underwriting")
      .withColumn("_rn", F.row_number().over(uw_win))
      .filter(F.col("_rn") == 1)
      .select("policy_id",
              F.col("risk_score").alias("policy_risk_score"),
              F.col("risk_category").alias("policy_risk_category")))

c360 = (clm
        .join(pol, "policy_id", "left")
        .join(cust, "customer_id", "left")
        .join(uw, "policy_id", "left"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Derive Ã¢ÂÂ aging, severity, approval behaviour

# COMMAND ----------

OPEN_STATUSES = ["OPEN", "UNDER REVIEW"]

c360 = (c360
    .withColumn("claim_status", F.upper(F.trim("claim_status")))
    .withColumn("loss_state", F.upper(F.trim("loss_state")))
    .withColumn("claim_type", F.trim("claim_type"))
    .withColumn("reporting_lag_days", F.datediff("reported_date", "loss_date"))
    .withColumn("settlement_days", F.datediff("closed_date", "reported_date"))
    .withColumn("is_open", F.col("claim_status").isin(OPEN_STATUSES))
    .withColumn("days_open",
                F.when(F.col("is_open"),
                       F.datediff(F.current_date(), F.col("reported_date"))))
    .withColumn("reported_amount", F.coalesce(F.col("reported_amount"), F.lit(0.0)))
    .withColumn("approved_amount", F.coalesce(F.col("approved_amount"), F.lit(0.0)))
    .withColumn("unapproved_amount", F.col("reported_amount") - F.col("approved_amount"))
    .withColumn("approval_ratio",
                F.when(F.col("reported_amount") > 0,
                       F.round(F.col("approved_amount") / F.col("reported_amount"), 4)))
    .withColumn("severity_band",
                F.when(F.col("approved_amount") >= 100000, "Catastrophic")
                 .when(F.col("approved_amount") >= 25000, "Large")
                 .when(F.col("approved_amount") >= 5000, "Medium")
                 .otherwise("Small"))
    .withColumn("loss_to_premium",
                F.when(F.col("policy_written_premium") > 0,
                       F.round(F.col("approved_amount") / F.col("policy_written_premium"), 4)))
    # triage queue: only where someone can actually act
    .withColumn("attention_flag",
                F.when(F.col("is_open") & (F.col("days_open") > 60), "OPEN_OVER_60_DAYS")
                 .when(F.col("is_open") & (F.col("days_open") > 30), "OPEN_OVER_30_DAYS")
                 .when((~F.col("is_open")) & (F.col("reported_amount") > 1000)
                       & (F.col("approval_ratio") < 0.25), "LOW_APPROVAL_RATIO")
                 .otherwise(None))
    .withColumn("_dq_status",
                F.when(F.col("claim_id").isNull(), "REJECTED")
                 .when(F.col("policy_id").isNull(), "WARN_NO_POLICY")
                 .otherwise("PASSED"))
    .withColumn("_gold_loaded_at", F.current_timestamp())
    .withColumn("_pipeline_run_id", F.lit(RUN_ID)))

COLS = [
    "claim_id", "policy_id", "customer_id", "claimant_name", "customer_type",
    "claim_type", "claim_status", "is_open", "loss_date", "reported_date", "closed_date",
    "loss_state", "cause_of_loss", "adjuster_id", "provider_id",
    "reporting_lag_days", "settlement_days", "days_open",
    "reported_amount", "approved_amount", "unapproved_amount", "approval_ratio", "severity_band",
    "line_of_business", "product_name", "policy_status", "policy_state",
    "policy_written_premium", "policy_risk_score", "policy_risk_category", "loss_to_premium",
    "attention_flag",
    "_dq_status", "_gold_loaded_at", "_pipeline_run_id",
]
final = c360.select(*[F.col(c) for c in COLS])

src_ids = clm.select("claim_id").distinct().count()
n = final.count()
if n != src_ids:
    raise ValueError(f"grain broken: {n} rows for {src_ids} claims")

print(f"claim_360: {n:,} rows = {src_ids:,} claims")

if MODE == "apply":
    write_delta(final, TARGET, mode="overwrite")
    audit_task(RUN_ID, "claim_360", "CLAIM_360", "SUCCESS", started)
    print(f"written {TARGET}")
else:
    print(f"preview: would write {TARGET}")
    final.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ### The three questions this product answers

# COMMAND ----------

if MODE == "apply":
    g = spark.table(TARGET)
    print(f"claims {g.count():,} ÃÂ· open {g.filter(F.col('is_open')).count():,} ÃÂ· "
          f"needing attention {g.filter(F.col('attention_flag').isNotNull()).count():,}")

    spark.sql(f"""
        SELECT attention_flag,
               COUNT(*)                                     AS claims,
               ROUND(SUM(reported_amount), 0)               AS reported,
               ROUND(SUM(approved_amount), 0)               AS approved,
               ROUND(AVG(approval_ratio), 3)                AS avg_approval_ratio
        FROM {TARGET}
        WHERE attention_flag IS NOT NULL
        GROUP BY attention_flag ORDER BY claims DESC
    """).show(truncate=False)

    spark.sql(f"""
        SELECT severity_band, COUNT(*) claims,
               ROUND(SUM(approved_amount), 0) approved,
               ROUND(AVG(reporting_lag_days), 1) avg_lag_days,
               ROUND(AVG(settlement_days), 1)    avg_settlement_days
        FROM {TARGET}
        GROUP BY severity_band
        ORDER BY approved DESC
    """).show(truncate=False)
