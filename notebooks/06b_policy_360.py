# Databricks notebook source
# MAGIC %md
# MAGIC # 06b ÃÂÃÂ· Policy 360
# MAGIC Insurance use case: one row per policy, joined across the policy, customer, coverage,
# MAGIC premium, claims and underwriting tables.
# MAGIC
# MAGIC Runs inside the existing pipeline ÃÂ¢ÃÂÃÂ same run id, same audit, same job.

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

for _n, _d in (("pipeline_run_id", ""), ("mode", "apply")):
    dbutils.widgets.text(_n, _d)

RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or rid("RUN")
MODE = dbutils.widgets.get("mode").strip().lower()
started = now()

SOURCE_TABLES = ["policies", "customers", "policy_coverages",
                 "premium_transactions", "claims", "underwriting"]

print(f"run {RUN_ID} ÃÂÃÂ· mode {MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1 ÃÂÃÂ· Land the domain tables into our catalog

# COMMAND ----------

# the six domain tables now arrive through 01â02â03 (silver), not a copy here


# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 ÃÂÃÂ· Build policy_360

# COMMAND ----------

from pyspark.sql import Window

from pyspark.sql import Window

# effective_date arrives as a string with occasional malformed values (e.g. '31/31/2025');
# parse tolerantly so one bad row does not fail the product build.
pol = (spark.table("insurance.silver.policies")
       .withColumn("effective_date",
                   F.coalesce(F.try_to_date("effective_date", "MM/dd/yyyy"),
                              F.try_to_date("effective_date", "dd/MM/yyyy"),
                              F.try_to_date("effective_date")))
       .withColumn("effective_date_raw", F.col("effective_date")))
dup = pol.count() - pol.select("policy_id").distinct().count()
if dup > 0:
    raise ValueError(f"policies is not unique on policy_id ÃÂ¢ÃÂÃÂ {dup} duplicates, resolve before building")

cust = (spark.table("insurance.silver.customers")
        .withColumn("_rn", F.row_number().over(
            Window.partitionBy("customer_id").orderBy(F.col("created_at").desc_nulls_last())))
        .filter(F.col("_rn") == 1)
        .select("customer_id", "first_name", "last_name", "city",
                F.col("state").alias("customer_state"), "customer_type"))

cov = (spark.table("insurance.silver.policy_coverages")
       .groupBy("policy_id")
       .agg(F.count("*").alias("coverage_count"),
            F.sum("coverage_limit").alias("total_coverage_limit"),
            F.sum("coverage_premium").alias("total_coverage_premium"),
            F.min("deductible").alias("min_deductible"),
            F.max("deductible").alias("max_deductible")))

prem = (spark.table("insurance.silver.premium_transactions")
        .groupBy("policy_id")
        .agg(F.count("*").alias("premium_txn_count"),
             F.sum(F.when(F.upper(F.col("transaction_type")) == "PAYMENT",
                          F.col("amount")).otherwise(F.lit(0))).alias("premium_collected"),
             F.max("transaction_date").alias("last_payment_date")))

clm = (spark.table("insurance.silver.claims")
       .groupBy("policy_id")
       .agg(F.count("*").alias("claims_count"),
            F.sum(F.when(F.upper(F.col("claim_status")).isin("OPEN", "UNDER REVIEW"), 1)
                   .otherwise(0)).alias("open_claims"),
            F.sum("reported_amount").alias("claims_reported_amount"),
            F.sum("approved_amount").alias("claims_approved_amount"),
            F.max("reported_date").alias("last_claim_date")))

uw_win = Window.partitionBy("policy_id").orderBy(F.col("decision_date").desc_nulls_last())
uw = (spark.table("insurance.silver.underwriting")
      .withColumn("_rn", F.row_number().over(uw_win))
      .filter(F.col("_rn") == 1)
      .select("policy_id",
              F.col("decision").alias("uw_decision"),
              F.col("risk_score").alias("uw_risk_score"),
              F.col("risk_category").alias("uw_risk_category"),
              F.col("decision_date").alias("uw_decision_date")))

p360 = (pol
        .join(cust, "customer_id", "left")
        .join(cov, "policy_id", "left")
        .join(prem, "policy_id", "left")
        .join(clm, "policy_id", "left")
        .join(uw, "policy_id", "left"))

p360 = (p360
    .withColumn("customer_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
    .withColumn("policy_age_days", F.datediff(F.current_date(), F.col("effective_date")))
    .withColumn("days_to_expiry", F.datediff(F.col("expiration_date"), F.current_date()))
    .withColumn("is_active", F.upper(F.col("policy_status")) == "ACTIVE")
    .withColumn("loss_ratio",
                F.when(F.col("premium_amount") > 0,
                       F.round(F.coalesce(F.col("claims_approved_amount"), F.lit(0))
                               / F.col("premium_amount"), 4)))
    .withColumn("_dq_status",
                F.when(F.col("policy_id").isNull(), "REJECTED")
                 .when(F.col("customer_id").isNull(), "WARN_NO_CUSTOMER")
                 .otherwise("PASSED"))
    .withColumn("_gold_loaded_at", F.current_timestamp())
    .withColumn("_pipeline_run_id", F.lit(RUN_ID)))

FINAL_COLS = [
    "policy_id", "customer_id", "customer_name", "customer_type",
    "customer_state", "state",
    "line_of_business", "product_name", "policy_status", "effective_date", "expiration_date",
    "premium_amount", "billing_frequency", "underwriting_tier", "renewal_indicator", "agent_id",
    "coverage_count", "total_coverage_limit", "total_coverage_premium", "min_deductible", "max_deductible",
    "premium_txn_count", "premium_collected", "last_payment_date",
    "claims_count", "open_claims", "claims_reported_amount", "claims_approved_amount", "last_claim_date",
    "uw_decision", "uw_risk_score", "uw_risk_category", "uw_decision_date",
    "policy_age_days", "days_to_expiry", "is_active", "loss_ratio",
    "_dq_status", "_gold_loaded_at", "_pipeline_run_id",
]
# columns approved through the review card Ã¢ÂÂ a row, not an edit
_spec = (spark.table(f"{CTL}.ctl_gold_column")
              .filter((F.col("product_id") == "policy_360") & (F.col("status") == "APPROVED"))
              .orderBy("column_name").collect())
for _s in _spec:
    if _s["column_name"] not in FINAL_COLS:
        p360 = p360.withColumn(_s["column_name"], F.expr(_s["expression"]))
        FINAL_COLS.append(_s["column_name"])
        print(f"approved column added: {_s['column_name']}")

final = p360.select(*[F.col(c) for c in FINAL_COLS])

TARGET = f"{GLD}.policy_360"
src_ids = pol.select("policy_id").distinct().count()
fact_ids = final.select("policy_id").distinct().count()
n = final.count()
if n != src_ids:
    raise ValueError(f"grain broken: {n} rows for {src_ids} policies")
print(f"grain check ok: {n:,} rows = {src_ids:,} policies")
print(f"policy_360: {n:,} rows from {pol.count():,} policies")

if MODE == "apply":
    write_delta(final, TARGET, mode="overwrite")
    audit_task(RUN_ID, "06b_policy_360", "POLICY_360", "SUCCESS", started)
    print(f"written {TARGET}")
else:
    print(f"preview: would write {TARGET}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 ÃÂÃÂ· Self-check

# COMMAND ----------

if MODE == "apply":
    g = spark.table(TARGET)
    total = g.count()
    distinct_ids = g.select("policy_id").distinct().count()
    no_cust = g.filter(F.col("customer_id").isNull()).count()
    with_claims = g.filter(F.col("claims_count") > 0).count()
    print(f"rows                : {total:,}")
    print(f"distinct policy_id  : {distinct_ids:,}  {'OK' if total == distinct_ids else 'DUPLICATED'}")
    print(f"policies w/o customer: {no_cust:,}")
    print(f"policies with claims : {with_claims:,}")

    spark.sql(f"""
        SELECT line_of_business,
               COUNT(*)                                   AS policies,
               ROUND(SUM(premium_amount), 2)              AS premium,
               ROUND(SUM(COALESCE(claims_approved_amount, 0)), 2) AS claims_approved,
               ROUND(AVG(loss_ratio), 3)                  AS avg_loss_ratio
        FROM {TARGET}
        GROUP BY line_of_business
        ORDER BY premium DESC
    """).show(truncate=False)
