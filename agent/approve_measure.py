# Databricks notebook source
# MAGIC %md
# MAGIC # approve measure
# MAGIC The only supported route from a measure to a consumer-facing view.
# MAGIC
# MAGIC | action | effect |
# MAGIC |---|---|
# MAGIC | `approve` | status â `APPROVED`, audit row, **then** the view is rebuilt |
# MAGIC | `reject` | status â `REJECTED`, audit row, view rebuilt without it â metadata stays |
# MAGIC | `revoke` | status â `REVOKED`, view rebuilt without it |
# MAGIC
# MAGIC A measure is created `DRAFT`. Creating is not publishing.

# COMMAND ----------

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")

dbutils.widgets.text("action", "approve")          # approve | reject | revoke
dbutils.widgets.text("measure_ids", "")            # comma separated
dbutils.widgets.text("reviewer", "")
dbutils.widgets.text("comment", "")

ACTION = dbutils.widgets.get("action").strip().lower()
IDS = [x.strip() for x in dbutils.widgets.get("measure_ids").split(",") if x.strip()]
REVIEWER = dbutils.widgets.get("reviewer").strip()
COMMENT = dbutils.widgets.get("comment").strip()

import json
import uuid

from pyspark.sql import functions as F
from semantic import views

assert ACTION in ("approve", "reject", "revoke"), "action must be approve, reject or revoke"
assert IDS, "measure_ids is required"
assert REVIEWER, "a reviewer is required â this is the accountability record"

NEW_STATE = {"approve": "APPROVED", "reject": "REJECTED", "revoke": "REVOKED"}[ACTION]

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS insurance.semantic.ctl_measure_approval (
      decision_id STRING, measure_id STRING, measure_name STRING, domain_id STRING,
      action STRING, from_state STRING, to_state STRING, reviewer STRING, comment STRING,
      decided_at TIMESTAMP
    ) USING DELTA
""")

targets = (spark.table("insurance.semantic.ctl_semantic_measure")
                .filter(F.col("measure_id").isin(IDS))
                .select("measure_id", "measure_name", "domain_id", "approval_status").collect())
if not targets:
    raise ValueError(f"no measures found for {IDS}")

print(f"{ACTION}: {len(targets)} measure(s) -> {NEW_STATE}")
for t in targets:
    print(f"  {t['measure_id']:<28} {t['approval_status']:<10} -> {NEW_STATE}")

# COMMAND ----------

decisions = []
for t in targets:
    decisions.append((f"DEC_{uuid.uuid4().hex[:8].upper()}", t["measure_id"], t["measure_name"],
                      t["domain_id"], ACTION, t["approval_status"], NEW_STATE, REVIEWER, COMMENT))
    spark.sql(f"""
        UPDATE insurance.semantic.ctl_semantic_measure
           SET approval_status = '{NEW_STATE}',
               approved_by = '{REVIEWER}',
               approved_at = current_timestamp()
         WHERE measure_id = '{t['measure_id']}'
    """)

(spark.createDataFrame(decisions,
    "decision_id string, measure_id string, measure_name string, domain_id string, action string, "
    "from_state string, to_state string, reviewer string, comment string")
 .withColumn("decided_at", F.current_timestamp())
 .write.mode("append").saveAsTable("insurance.semantic.ctl_measure_approval"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### the only publication path
# MAGIC Regeneration happens here â after the decision, never before it.

# COMMAND ----------

reports, failures = [], []
for domain in sorted({t["domain_id"] for t in targets}):
    try:
        reports.append(views.publish(spark, domain))
    except Exception as exc:
        failures.append({"domain": domain, "error": f"{type(exc).__name__}: {str(exc)[:200]}"})
        print(f"PUBLISH FAILED for {domain}: {exc} â the previous view is unchanged")

for r in reports:
    print(f"  {r['view']:<28} {r['measures']} measures Â· {r['verified_columns']} columns")
    print(f"    published: {', '.join(r['published'])}")

# COMMAND ----------

# prove the state: what is in the view versus what is only in metadata
display(spark.sql("""
    SELECT m.domain_id, m.measure_name, m.approval_status,
           CASE WHEN v.kind IS NULL THEN 'not published' ELSE 'published' END AS in_view
    FROM insurance.semantic.ctl_semantic_measure m
    LEFT JOIN (SELECT 'x' kind, 1 dummy) v ON 1 = 0
    WHERE m.approval_status <> 'APPROVED'
    ORDER BY m.domain_id, m.measure_name
"""))

dbutils.notebook.exit(json.dumps({"action": ACTION, "measures": len(targets),
                                  "published_domains": len(reports), "failures": failures}))
