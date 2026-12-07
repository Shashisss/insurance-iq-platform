# Databricks notebook source
# MAGIC %md
# MAGIC # budget check
# MAGIC Recomputes what each agent has spent this month from `ctl_agent_execution_log`, compares it to the cap,
# MAGIC and flips the agent to `BLOCKED` when it is over.
# MAGIC
# MAGIC The agents read this row before calling a model, so the cap is enforced, not advisory.

# COMMAND ----------

dbutils.widgets.text("mode", "apply")
MODE = dbutils.widgets.get("mode").strip().lower()

import json

from pyspark.sql import functions as F

spend = spark.sql("""
    SELECT agent_id,
           ROUND(SUM(COALESCE(CAST(get_json_object(output_payload, '$.cost_usd') AS DOUBLE), 0)), 4) AS spent
    FROM insurance.control.ctl_agent_execution_log
    WHERE date_format(started_at, 'yyyy-MM') = date_format(current_date(), 'yyyy-MM')
    GROUP BY 1
""").collect()

budgets = spark.sql("""
    SELECT agent_id, period, cap_usd, spent_usd, status
    FROM insurance.control.ctl_agent_budget
    WHERE period = date_format(current_date(), 'yyyy-MM')
""").collect()

spent_by = {r["agent_id"]: r["spent"] for r in spend}
out = []
for b in budgets:
    s = spent_by.get(b["agent_id"], 0.0) or 0.0
    status = "BLOCKED" if s >= (b["cap_usd"] or 0) else "OK"
    out.append((b["agent_id"], s, b["cap_usd"], status))
    print(f"  {b['agent_id']:<28} spent ${s:>7.4f} of ${b['cap_usd']:<5} -> {status}")

# COMMAND ----------

if MODE == "apply":
    for agent_id, s, cap, status in out:
        spark.sql(f"""
            UPDATE insurance.control.ctl_agent_budget
               SET spent_usd = {s}, status = '{status}', checked_at = current_timestamp()
             WHERE agent_id = '{agent_id}' AND period = date_format(current_date(),'yyyy-MM')
        """)

display(spark.sql("""SELECT agent_id, period, cap_usd, spent_usd, status, checked_at
                     FROM insurance.control.ctl_agent_budget ORDER BY agent_id"""))

dbutils.notebook.exit(json.dumps({"agents": len(out), "blocked": sum(1 for x in out if x[3] == "BLOCKED")}))
