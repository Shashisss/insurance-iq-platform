# Databricks notebook source
# MAGIC %md
# MAGIC # 20 ÃÂ· Customer 360
# MAGIC One row per customer: how many policies they hold, what they pay, what they've claimed,
# MAGIC and how long they've been with us.
# MAGIC
# MAGIC Reuses the bronze tables landed by `06b_policy_360` Ã¢ÂÂ no extra ingestion.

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

TARGET = f"{GLD}.customer_360"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Build

# COMMAND ----------

# customers carries at least one duplicated customer_id Ã¢ÂÂ keep the latest record
cust = (spark.table("insurance.silver.customers")
        .withColumn("_rn", F.row_number().over(
            Window.partitionBy("customer_id").orderBy(F.col("created_at").desc_nulls_last())))
        .filter(F.col("_rn") == 1)
        .select("customer_id", "first_name", "last_name", "city",
                F.col("state").alias("state"), "customer_type", "is_active", "created_at"))

pol = (spark.table("insurance.silver.policies")
       .groupBy("customer_id")
       .agg(F.count("*").alias("policies_total"),
            F.sum(F.when(F.upper(F.col("policy_status")) == "ACTIVE", 1).otherwise(0)).alias("policies_active"),
            F.sum("premium_amount").alias("premium_total"),
            F.round(F.avg("premium_amount"), 2).alias("premium_avg"),
            F.countDistinct("line_of_business").alias("lines_of_business"),
            F.min("effective_date").alias("first_policy_date"),
            F.max("expiration_date").alias("latest_expiry_date")))

clm = (spark.table("insurance.silver.claims")
       .filter(F.col("customer_id").isNotNull())
       .groupBy("customer_id")
       .agg(F.count("*").alias("claims_total"),
            F.sum(F.when(F.upper(F.col("claim_status")).isin("OPEN", "UNDER REVIEW"), 1)
                   .otherwise(0)).alias("claims_open"),
            F.sum("reported_amount").alias("claims_reported_amount"),
            F.sum("approved_amount").alias("claims_approved_amount"),
            F.max("reported_date").alias("last_claim_date")))

prem = (spark.table("insurance.silver.premium_transactions")
        .filter(F.col("customer_id").isNotNull())
        .groupBy("customer_id")
        .agg(F.sum(F.when(F.upper(F.col("transaction_type")) == "PAYMENT", F.col("amount"))
                   .otherwise(F.lit(0))).alias("premium_collected"),
             F.max("transaction_date").alias("last_payment_date")))

c360 = (cust
        .join(pol, "customer_id", "left")
        .join(clm, "customer_id", "left")
        .join(prem, "customer_id", "left"))

c360 = (c360
    .withColumn("customer_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
    .withColumn("tenure_days", F.datediff(F.current_date(), F.col("created_at")))
    .withColumn("claims_per_policy",
                F.when(F.col("policies_total") > 0,
                       F.round(F.col("claims_total") / F.col("policies_total"), 2)))
    .withColumn("loss_ratio",
                F.when(F.col("premium_total") > 0,
                       F.round(F.coalesce(F.col("claims_approved_amount"), F.lit(0))
                               / F.col("premium_total"), 4)))
    .withColumn("_dq_status",
                F.when(F.col("policies_total").isNull(), "WARN_NO_POLICY").otherwise("PASSED"))
    .withColumn("_gold_loaded_at", F.current_timestamp())
    .withColumn("_pipeline_run_id", F.lit(RUN_ID)))

COLS = [
    "customer_id", "customer_name", "customer_type", "city", "state", "is_active",
    "policies_total", "policies_active", "lines_of_business", "premium_total", "premium_avg",
    "premium_collected", "last_payment_date",
    "claims_total", "claims_open", "claims_reported_amount", "claims_approved_amount",
    "last_claim_date", "claims_per_policy", "loss_ratio",
    "first_policy_date", "latest_expiry_date", "tenure_days",
    "_dq_status", "_gold_loaded_at", "_pipeline_run_id",
]
final = c360.select(*[F.col(c) for c in COLS])

src_ids = cust.select("customer_id").distinct().count()
n = final.count()
if n != src_ids:
    raise ValueError(f"grain broken: {n} rows for {src_ids} customers")

print(f"customer_360: {n:,} rows = {src_ids:,} customers")

if MODE == "apply":
    write_delta(final, TARGET, mode="overwrite")
    audit_task(RUN_ID, "20_customer_360", "CUSTOMER_360", "SUCCESS", started)
    print(f"written {TARGET}")
else:
    print(f"preview: would write {TARGET}")

# COMMAND ----------

if MODE == "apply":
    g = spark.table(TARGET)
    print(f"rows {g.count():,} ÃÂ· distinct {g.select('customer_id').distinct().count():,} ÃÂ· "
          f"with policies {g.filter(F.col('policies_total') > 0).count():,} ÃÂ· "
          f"with claims {g.filter(F.col('claims_total') > 0).count():,}")
    spark.sql(f"""
        SELECT customer_type, COUNT(*) customers,
               ROUND(AVG(policies_total), 2) avg_policies,
               ROUND(AVG(premium_total), 2)   avg_premium,
               ROUND(AVG(claims_total), 2)    avg_claims
        FROM {TARGET} GROUP BY customer_type ORDER BY customers DESC
    """).show(truncate=False)
