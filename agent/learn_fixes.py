# Databricks notebook source
# MAGIC %md
# MAGIC # learn fixes
# MAGIC The recovery agent's memory. Every repair attempt is scored against what happened next; the score
# MAGIC decides how much autonomy that fix earns.
# MAGIC
# MAGIC | evidence | state | what `recover` does |
# MAGIC |---|---|---|
# MAGIC | 3 applied, 0 failed | `AUTO` | executes without asking |
# MAGIC | 2 failed | `RETIRED` | never tries it again; escalates |
# MAGIC | 1 applied, no failure yet | `OBSERVED` | still proposed, watched |
# MAGIC | proposed, never applied | `PROPOSED` | unchanged |
# MAGIC
# MAGIC It never promotes an action that touches meaning â the promotion can only choose among repairs
# MAGIC that are already on the safe list.

# COMMAND ----------

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")

from pyspark.sql import functions as F

CTL = "insurance.control"
AUD = "insurance.audit"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CTL}.ctl_fix_memory (
      fingerprint STRING, action STRING, attempts INT, applied INT, succeeded INT, failed INT,
      success_rate DOUBLE, state STRING, last_outcome STRING, last_seen TIMESTAMP,
      promoted_at TIMESTAMP, note STRING
    ) USING DELTA
""")

rec = spark.table(f"{CTL}.ctl_incident_recovery")
runs = spark.table(f"{AUD}.audit_pipeline_run").select("pipeline_run_id", "status", "started_at").collect()

# proxy for "did it work": a SUCCESS run started after the repair, with no later FAILED run before it
def next_run_ok(created_at):
    later = sorted([r for r in runs if r["started_at"] and r["started_at"] > created_at],
                   key=lambda r: r["started_at"])
    return bool(later) and later[0]["status"] == "SUCCESS"

rows = rec.select("fingerprint", "action", "outcome", "created_at").collect()

agg = {}
for r in rows:
    key = (r["fingerprint"], r["action"])
    a = agg.setdefault(key, {"attempts": 0, "applied": 0, "succeeded": 0, "failed": 0,
                             "last_outcome": None, "last_seen": None})
    a["attempts"] += 1
    a["last_outcome"] = r["outcome"]
    a["last_seen"] = r["created_at"]
    if r["outcome"] == "APPLIED":
        a["applied"] += 1
        if next_run_ok(r["created_at"]):
            a["succeeded"] += 1
        else:
            a["failed"] += 1

def state_of(a):
    if a["failed"] >= 2:
        return "RETIRED", "failed twice - escalated instead"
    if a["applied"] >= 3 and a["failed"] == 0:
        return "AUTO", "three clean repairs - promoted"
    if a["applied"] > 0:
        return "OBSERVED", "applied, watching the outcome"
    return "PROPOSED", "never applied - unchanged"

out = []
for (fp, action), a in agg.items():
    st, note = state_of(a)
    rate = round(a["succeeded"] / a["applied"], 3) if a["applied"] else None
    out.append((fp, action, a["attempts"], a["applied"], a["succeeded"], a["failed"],
                rate, st, a["last_outcome"], a["last_seen"], None, note))

print(f"{len(out)} fix(es) scored")
for o in out:
    print(f"  {o[7]:<9} {o[1]:<26} applied={o[3]} ok={o[4]} failed={o[5]}")

# COMMAND ----------

if out:
    df = spark.createDataFrame(out,
        "fingerprint string, action string, attempts int, applied int, succeeded int, failed int, "
        "success_rate double, state string, last_outcome string, last_seen timestamp, "
        "promoted_at timestamp, note string")

    df.createOrReplaceTempView("incoming")

    spark.sql(f"""
        MERGE INTO {CTL}.ctl_fix_memory m
        USING incoming i
        ON m.fingerprint = i.fingerprint AND m.action = i.action
        WHEN MATCHED THEN UPDATE SET
          m.attempts = i.attempts, m.applied = i.applied, m.succeeded = i.succeeded,
          m.failed = i.failed, m.success_rate = i.success_rate, m.state = i.state,
          m.last_outcome = i.last_outcome, m.last_seen = i.last_seen, m.note = i.note,
          m.promoted_at = CASE WHEN i.state = 'AUTO' AND m.promoted_at IS NULL
                               THEN current_timestamp() ELSE m.promoted_at END
        WHEN NOT MATCHED THEN INSERT *
    """)

display(spark.table(f"{CTL}.ctl_fix_memory").orderBy(F.col("state"), F.col("action")))
