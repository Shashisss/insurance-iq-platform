# Databricks notebook source
# MAGIC %md
# MAGIC # 99 Â· Close run
# MAGIC Last task of the job, wired with `run_if: ALL_DONE` so it executes even when an upstream task
# MAGIC failed. Closes the `audit_pipeline_run` row opened by `00b_open_run`.
# MAGIC
# MAGIC The verdict is derived from what actually ran: any task row with `FAILED`, or fewer successful
# MAGIC task rows than the pipeline has stages, means the run failed â that covers skipped tasks too,
# MAGIC since a skipped stage writes nothing.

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

for _n, _d in (("pipeline_run_id", ""), ("object_id", "CLAIMS"), ("expected_stages", "7")):
    dbutils.widgets.text(_n, _d)

RUN_ID = dbutils.widgets.get("pipeline_run_id").strip()
OBJECT = dbutils.widgets.get("object_id").strip().upper()
EXPECTED = int(dbutils.widgets.get("expected_stages").strip() or 7)

if not RUN_ID:
    raise ValueError("pipeline_run_id is required")

tasks = spark.table(f"{AUD}.audit_task_execution").filter(F.col("pipeline_run_id") == RUN_ID)

# a task may be attempted more than once (retry). A stage is complete if ANY attempt
# succeeded or warned; it is failed only if it never got there. This also survives the
# case where close_run executes before a retry has finished.
per_task = tasks.groupBy("task_name").agg(
    F.max(F.when(F.col("status").isin("SUCCESS", "WARNING"), 1).otherwise(0)).alias("ok_any"),
    F.max(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_any"))

ok = per_task.filter(F.col("ok_any") == 1).count()
bad = per_task.filter((F.col("ok_any") == 0) & (F.col("failed_any") == 1)).count()
missing = max(EXPECTED - ok, 0)

# a retry may still be in flight when this task runs (run_if ALL_DONE). Give it a
# bounded window to finish rather than recording a verdict we know can be stale.
import time as _time
for _attempt in range(3):
    if bad == 0 and missing == 0:
        break
    print(f"incomplete ({missing} stage(s) not yet successful) - re-checking in 60s")
    _time.sleep(60)
    tasks = spark.table(f"{AUD}.audit_task_execution").filter(F.col("pipeline_run_id") == RUN_ID)
    per_task = tasks.groupBy("task_name").agg(
        F.max(F.when(F.col("status").isin("SUCCESS", "WARNING"), 1).otherwise(0)).alias("ok_any"),
        F.max(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("failed_any"))
    ok = per_task.filter(F.col("ok_any") == 1).count()
    bad = per_task.filter((F.col("ok_any") == 0) & (F.col("failed_any") == 1)).count()
    missing = max(EXPECTED - ok, 0)

status = "SUCCESS" if (bad == 0 and missing == 0) else "FAILED"

# counts, guarded â a failed run may never have written bronze or gold
bronze_n = gold_n = 0
try:
    bronze_fqn = source_context(OBJECT)["target_fqn"]
    if spark.catalog.tableExists(bronze_fqn):
        bronze_n = spark.table(bronze_fqn).count()
except Exception as e:
    print(f"bronze count skipped: {type(e).__name__}")

# target_count reflects the primary 360 product; both are printed for context
policy_n = customer_n = 0
if spark.catalog.tableExists(f"{GLD}.policy_360"):
    policy_n = spark.table(f"{GLD}.policy_360").count()
if spark.catalog.tableExists(f"{GLD}.customer_360"):
    customer_n = spark.table(f"{GLD}.customer_360").count()
gold_n = policy_n

# agent proposal backlog - visible on every run, next to the data quality results
try:
    awaiting = spark.sql(f"""
        SELECT COUNT(*) AS c FROM {CTL}.ctl_dq_rule_master
        WHERE dq_rule_id LIKE 'AGT_%' AND approval_status <> 'APPROVED'
    """).collect()[0]["c"]
    print(f"agent proposals awaiting approval: {awaiting}")
except Exception as e:
    awaiting = "(unavailable)"
    print(f"agent backlog check skipped: {type(e).__name__}")

audit_run_close(RUN_ID, status, bronze_n, gold_n)

print(f"run closed : {RUN_ID} -> {status}")
print(f"tasks      : {ok} succeeded, {bad} failed, {missing} not run (expected {EXPECTED})")
print(f"counts     : bronze={bronze_n:,} policy_360={policy_n:,} customer_360={customer_n:,}")
print(f"agent queue: {awaiting} proposal(s) awaiting approval")

# COMMAND ----------

spark.table(f"{AUD}.audit_pipeline_run") \
     .filter(F.col("pipeline_run_id") == RUN_ID) \
     .select("pipeline_run_id", "status", "started_at", "completed_at",
             "source_count", "target_count",
             (F.unix_timestamp("completed_at") - F.unix_timestamp("started_at")).alias("seconds")) \
     .display()
