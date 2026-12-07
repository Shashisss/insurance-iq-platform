# Databricks notebook source
# MAGIC %md
# MAGIC # recover
# MAGIC The hands for the incident memory. Runs **before** discovery, reads the open incidents, and applies the
# MAGIC safe subset of their proposed actions so the run does not fail the same way twice.
# MAGIC
# MAGIC | action | applied when | guard |
# MAGIC |---|---|---|
# MAGIC | `retry` | always | nothing to change; recorded so the run knows the failure was transient |
# MAGIC | `deactivate_orphan_mapping` | the mapped column is gone **and** nothing downstream needs it | the column must appear in **no gold product** and in **no measure expression** |
# MAGIC | `rerun_stage` | not here | a stage cannot be restarted from inside another run Ã¢ÂÂ flagged |
# MAGIC | `prevent_test` / `escalate` | never | it is a code or business defect |
# MAGIC
# MAGIC Recovery may rearrange things. It may not decide them.

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "")
dbutils.widgets.text("mode", "apply")
dbutils.widgets.text("max_actions", "10")

RUN_ID = dbutils.widgets.get("pipeline_run_id").strip()
MODE = dbutils.widgets.get("mode").strip().lower()
MAX = int(dbutils.widgets.get("max_actions") or "10")

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")

import json
import re
import uuid

from pyspark.sql import functions as F

from common.config import AUD, CTL
from common.identifiers import now
from audit.writer import audit_task

RUN_ID = RUN_ID or f"RECOVER_{uuid.uuid4().hex[:8].upper()}"
started = now()

# COMMAND ----------

spark.sql("""
    CREATE TABLE IF NOT EXISTS insurance.control.ctl_incident_recovery (
      recovery_id STRING, run_id STRING, fingerprint STRING, action STRING, object_id STRING,
      detail STRING, outcome STRING, created_at TIMESTAMP
    ) USING DELTA
""")

open_incidents = (spark.table("insurance.control.ctl_incident")
                       .filter((F.col("status") == "OPEN") &
                               F.col("action_proposed").isin(["retry", "deactivate_orphan_mapping", "rerun_stage"]))
                       .orderBy(F.col("occurrences").desc())
                       .limit(MAX).collect())

print(f"open incidents with an applicable action: {len(open_incidents)}")

# learned autonomy: ctl_fix_memory says which repairs have earned the right to run unattended
try:
    _mem = {(r["fingerprint"], r["action"]): (r["state"], r["success_rate"], r["applied"], r["failed"])
            for r in spark.table("insurance.control.ctl_fix_memory").collect()}
except Exception:
    _mem = {}


def memory_of(fp, action):
    return _mem.get((fp, action), (None, None, 0, 0))

# COMMAND ----------

def orphan_mappings(object_id):
    """Active mappings whose source column is no longer in the landed table.

    Resolved from the data, not from the error text: the fingerprint normalises ids away, so the
    message cannot be trusted to carry a usable column name.
    """
    tgt = (spark.table("insurance.control.ctl_source_object")
                .filter(F.col("object_id") == object_id)
                .select("target_schema", "target_table").collect())
    if not tgt:
        return [], None
    table = f"insurance.{tgt[0]['target_schema']}.{tgt[0]['target_table']}"
    try:
        cols = {c.lower() for c in spark.table(table).columns}
    except Exception:
        return [], None
    maps = (spark.table("insurance.control.ctl_column_mapping")
                 .filter((F.col("object_id") == object_id) & (F.col("active_flag") == True))
                 .select("mapping_id", "source_column").collect())
    orphans = [m for m in maps if (m["source_column"] or "").lower() not in cols]
    return [m["mapping_id"] for m in orphans], [m["source_column"] for m in orphans]


def referenced_downstream(column):
    """Is this column used by a gold product or a measure? If yes, we must not silently remove it."""
    if not column:
        return True, "no column resolved"
    gold = spark.sql(f"""
        SELECT COUNT(*) FROM insurance.information_schema.columns
        WHERE table_schema = 'gold' AND lower(column_name) = '{column.lower()}'
    """).collect()[0][0]
    meas = spark.sql(f"""
        SELECT COUNT(*) FROM insurance.semantic.ctl_semantic_measure
        WHERE contains(lower(sql_expression), '{column.lower()}')
    """).collect()[0][0]
    if gold or meas:
        return True, f"referenced by {gold} gold column(s) and {meas} measure(s)"
    return False, "not referenced by any gold product or measure"

# COMMAND ----------

results = []
for inc in open_incidents:
    action = inc["action_proposed"]
    outcome, detail = "NO_OP", ""

    _state, _rate, _ok, _fail = memory_of(inc["fingerprint"], action)

    if _state == "RETIRED":
        outcome, detail = "ESCALATED", f"retired by memory: {_fail} failure(s) after a repair"
    elif action == "retry":
        outcome, detail = "NO_OP", "transient by classification Ã¢ÂÂ nothing to change; the stage retries by itself"

    elif action == "deactivate_orphan_mapping":
        ids, cols_ = orphan_mappings(inc["object_id"])
        if not ids:
            outcome, detail = "NO_OP", "no active mapping points at a missing column"
        else:
            needed = [c for c in cols_ if referenced_downstream(c)[0]]
            if needed:
                outcome, detail = "ESCALATED", f"{', '.join(needed)} still referenced downstream"
            elif MODE == "apply":
                spark.sql(f"""
                    UPDATE insurance.control.ctl_column_mapping
                       SET active_flag = false
                     WHERE mapping_id IN ({",".join("'" + m + "'" for m in ids)})
                """)
                outcome, detail = "APPLIED", f"deactivated {', '.join(ids)} for dropped column(s) {', '.join(cols_)}"
            else:
                outcome, detail = "WOULD_APPLY", f"would deactivate {', '.join(ids)}"

    elif action == "rerun_stage":
        outcome, detail = "ESCALATED", "a stage cannot be restarted from inside another run"

    results.append((f"REC_{uuid.uuid4().hex[:8].upper()}", RUN_ID, inc["fingerprint"], action,
                    inc["object_id"], detail, outcome))
    print(f"  {outcome:<10} {action:<26} {inc['object_id'] or '-':<14} {detail[:80]}")

# COMMAND ----------

if MODE == "apply" and results:
    (spark.createDataFrame(results,
        "recovery_id string, run_id string, fingerprint string, action string, object_id string, "
        "detail string, outcome string")
     .withColumn("created_at", F.current_timestamp())
     .write.mode("append").saveAsTable("insurance.control.ctl_incident_recovery"))

    applied = [r[2] for r in results if r[6] == "APPLIED"]
    for fp in applied:
        spark.sql(f"""
            UPDATE insurance.control.ctl_incident
               SET status = 'RESOLVED'
             WHERE fingerprint = '{fp}'
        """)
    print(f"applied {len(applied)} recovery action(s); incidents marked RESOLVED")

# COMMAND ----------

if MODE == "apply":
    audit_task(RUN_ID, "recover", "ALL", "SUCCESS", started)

summary = {}
for r in results:
    summary[r[6]] = summary.get(r[6], 0) + 1
display(spark.sql("""SELECT outcome, action, COUNT(*) n FROM insurance.control.ctl_incident_recovery
                     GROUP BY 1,2 ORDER BY 1,2"""))
dbutils.notebook.exit(json.dumps({"considered": len(results), "by_outcome": summary}))
