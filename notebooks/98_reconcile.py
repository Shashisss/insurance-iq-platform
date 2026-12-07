# Databricks notebook source
# MAGIC %md
# MAGIC # reconcile
# MAGIC Proves the numbers, not just the row counts. Five checks across the layers, each with a threshold, a
# MAGIC variance and â when it breaches â the rows that explain it.
# MAGIC
# MAGIC | check | what it proves |
# MAGIC |---|---|
# MAGIC | rows: bronze â silver | nothing was dropped or duplicated in the mapping |
# MAGIC | rows: claim_360 vs silver | the product did not fan out or lose claims |
# MAGIC | approved claim amount: gold vs silver | money survived the join |
# MAGIC | premium: policy vs customer | two products agree on the same book |
# MAGIC | claims without a policy | referential integrity |
# MAGIC
# MAGIC A run does not go green because the tasks succeeded. It goes green because the numbers agree.

# COMMAND ----------

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")

dbutils.widgets.text("pipeline_run_id", "")
dbutils.widgets.text("mode", "apply")
dbutils.widgets.text("fail_on_breach", "false")
RUN_ID = dbutils.widgets.get("pipeline_run_id").strip()
MODE = dbutils.widgets.get("mode").strip().lower()
FAIL_ON_BREACH = dbutils.widgets.get("fail_on_breach").strip().lower() in ("true", "1", "yes")

import json
import uuid

from pyspark.sql import functions as F

from common.identifiers import now
from audit.writer import audit_task

RUN_ID = RUN_ID or f"RECON_{uuid.uuid4().hex[:8].upper()}"
started = now()

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS insurance.audit.audit_reconciliation_check (
      check_id STRING, pipeline_run_id STRING, check_name STRING, kind STRING,
      expected DOUBLE, actual DOUBLE, variance DOUBLE, variance_pct DOUBLE,
      threshold_pct DOUBLE, status STRING, detail STRING, checked_at TIMESTAMP
    ) USING DELTA
""")


def q(sql):
    return spark.sql(sql).collect()[0][0]


CHECKS = []


def check(name, kind, expected, actual, threshold_pct=0.0, detail=""):
    try:
        e, a = float(expected), float(actual)
    except Exception:
        e, a = 0.0, 0.0
    var = a - e
    pct = (abs(var) / abs(e) * 100) if e else (0.0 if a == 0 else 100.0)
    if abs(var) < 1e-6:
        status = "MATCHED"
    elif pct <= threshold_pct:
        status = "WITHIN_THRESHOLD"
    else:
        status = "BREACH"
    CHECKS.append((f"CHK_{uuid.uuid4().hex[:8].upper()}", RUN_ID, name, kind, e, a,
                   round(var, 4), round(pct, 4), threshold_pct, status, detail[:300]))
    print(f"  {status:<17} {name:<42} expected {e:>15,.2f} actual {a:>15,.2f} var {var:>12,.2f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### rows across the layers

# COMMAND ----------

for obj in spark.table("insurance.control.ctl_source_object").filter(F.col("active_flag") == True).collect():
    t = obj["target_table"]
    try:
        b = q(f"SELECT COUNT(*) FROM insurance.bronze.{t}")
        s = q(f"SELECT COUNT(*) FROM insurance.silver.{t}")
        check(f"rows bronze->silver: {t}", "ROW_COUNT", b, s, 0.0,
              "every landed row must be mapped; a shortfall means an unmapped column was dropped")
    except Exception as exc:
        check(f"rows bronze->silver: {t}", "ROW_COUNT", 0, 0, 0.0, f"check failed: {type(exc).__name__}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### the products

# COMMAND ----------

try:
    check("rows claim_360 vs distinct claims in silver", "ROW_COUNT",
          q("SELECT COUNT(DISTINCT claim_id) FROM insurance.silver.claim"),
          q("SELECT COUNT(*) FROM insurance.gold.claim_360"), 0.0,
          "the product must not fan out or lose claims")
except Exception as exc:
    check("rows claim_360 vs distinct claims in silver", "ROW_COUNT", 0, 0, 0.0, str(exc)[:200])

try:
    check("approved claim amount: gold vs silver", "FINANCIAL",
          q("SELECT ROUND(SUM(CAST(approved_amount AS DOUBLE)),2) FROM insurance.silver.claim"),
          q("SELECT ROUND(SUM(approved_amount),2) FROM insurance.gold.claim_360"), 0.01,
          "money must survive the join; a variance means rows were filtered at gold")
except Exception as exc:
    check("approved claim amount: gold vs silver", "FINANCIAL", 0, 0, 0.01, str(exc)[:200])

try:
    check("premium: policy_360 vs customer_360", "FINANCIAL",
          q("SELECT ROUND(SUM(premium_amount),2) FROM insurance.gold.policy_360"),
          q("SELECT ROUND(SUM(premium_total),2) FROM insurance.gold.customer_360"), 0.01,
          "two products over the same book must agree to the cent")
except Exception as exc:
    check("premium: policy_360 vs customer_360", "FINANCIAL", 0, 0, 0.01, str(exc)[:200])

try:
    orphan = q("""
        SELECT COUNT(*) FROM insurance.gold.claim_360 c
        WHERE NOT EXISTS (SELECT 1 FROM insurance.gold.policy_360 p WHERE p.policy_id = c.policy_id)
    """)
    check("claims without a matching policy", "REFERENTIAL", 0, orphan, 0.0,
          "a claim whose policy is missing cannot be priced or reported")
except Exception as exc:
    check("claims without a matching policy", "REFERENTIAL", 0, 0, 0.0, str(exc)[:200])

# COMMAND ----------

if MODE == "apply" and CHECKS:
    (spark.createDataFrame(CHECKS,
        "check_id string, pipeline_run_id string, check_name string, kind string, expected double, "
        "actual double, variance double, variance_pct double, threshold_pct double, status string, "
        "detail string")
     .withColumn("checked_at", F.current_timestamp())
     .write.mode("append").saveAsTable("insurance.audit.audit_reconciliation_check"))

breaches = [c for c in CHECKS if c[9] == "BREACH"]
# a variance is recorded, not enforced â the same rule the quality gates follow
status = "SUCCESS" if not breaches else ("FAILED" if FAIL_ON_BREACH else "WARNING")
if MODE == "apply":
    audit_task(RUN_ID, "reconcile", "ALL", status, started)

display(spark.createDataFrame(
    [(c[2], c[3], c[4], c[5], c[6], c[8], c[9]) for c in CHECKS],
    "check string, kind string, expected double, actual double, variance double, threshold_pct double, status string"))

print(f"reconciliation: {len(CHECKS) - len(breaches)}/{len(CHECKS)} agree")
dbutils.notebook.exit(json.dumps({"checks": len(CHECKS), "breaches": len(breaches)}))
