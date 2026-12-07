# Databricks notebook source
# MAGIC %md
# MAGIC # publish views
# MAGIC Rebuilds the four metric views from **approved measures only**.
# MAGIC
# MAGIC Safe to run any time: each `CREATE OR REPLACE` is atomic, and a failure leaves the previous view
# MAGIC exactly as it was. This is the deterministic half of the approval lifecycle â it does not change any
# MAGIC status, it only publishes what has already been approved.

# COMMAND ----------

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")

dbutils.widgets.text("domain", "")      # empty = all four
dbutils.widgets.text("mode", "apply")

DOMAIN = dbutils.widgets.get("domain").strip().upper()
MODE = dbutils.widgets.get("mode").strip().lower()

import json

from semantic import views

DOMAINS = [DOMAIN] if DOMAIN else ["POL", "CLM", "CST", "FIN"]

reports = []
for d in DOMAINS:
    try:
        r = views.publish(spark, d, dry_run=(MODE != "apply"))
        reports.append(r)
        print(f"  {r['view']:<28} {r['measures']} measures Â· {r['columns']} columns"
              f"{' (dry run)' if r['dry_run'] else ''}")
        print(f"    {', '.join(r['published'])}")
    except Exception as exc:
        print(f"  PUBLISH FAILED {d}: {type(exc).__name__}: {str(exc)[:200]} â previous view kept")
        raise

# COMMAND ----------

# what exists in metadata but is deliberately not published
display(spark.sql("""
    SELECT domain_id, measure_name, approval_status, owner
    FROM insurance.semantic.ctl_semantic_measure
    WHERE approval_status <> 'APPROVED'
    ORDER BY domain_id, measure_name
"""))

dbutils.notebook.exit(json.dumps({"published": len(reports),
                                  "measures": sum(r["measures"] for r in reports)}))
