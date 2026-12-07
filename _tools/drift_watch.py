# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # drift watch
# MAGIC One screen for the self-test. Run it after each scenario.
# MAGIC
# MAGIC | panel | question |
# MAGIC |---|---|
# MAGIC | 1 | what changed in the source? |
# MAGIC | 2 | what did the agent decide? |
# MAGIC | 3 | what does silver hold now? |
# MAGIC | 4 | why did a stage stop? |
# MAGIC | 5 | what is not trusted? |
# MAGIC
# MAGIC No writes, no side effects â safe to run at any point. The last cell prints a count for every
# MAGIC panel, so you can tell at a glance that the queries actually executed.

# COMMAND ----------

dbutils.widgets.text("object_id", "CLAIMS_DRIFT")
OBJECT = dbutils.widgets.get("object_id").strip().upper()

from pyspark.sql import functions as F

cfg = (spark.table("insurance.control.ctl_source_object")
            .filter(F.col("object_id") == OBJECT)
            .select("target_schema", "target_table").collect())
if not cfg:
    raise ValueError(f"unknown object_id {OBJECT!r}")
TARGET = cfg[0]["target_table"]
SILVER = f"insurance.silver.{TARGET}"

print(f"object {OBJECT} Â· silver table {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1 Â· what changed

# COMMAND ----------

events = spark.sql(f"""
    SELECT column_name, event_type, previous_data_type, current_data_type,
           approval_status, is_initial_load, detected_at
    FROM insurance.control.ctl_source_schema_history
    WHERE object_id = '{OBJECT}'
    ORDER BY detected_at DESC, column_name
    LIMIT 12
""")
display(events)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 Â· what the agent decided

# COMMAND ----------

impacts = spark.sql("""
    SELECT column_name, event_type, impact_type, approval_status, recommendation
    FROM insurance.control.ctl_semantic_impact
    ORDER BY detected_at DESC
    LIMIT 10
""")
display(impacts)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3 Â· what silver holds now

# COMMAND ----------

silver_df = spark.table(SILVER)
cols = silver_df.columns
rows = silver_df.count()
mapped = (spark.table("insurance.control.ctl_column_mapping")
               .filter((F.col("object_id") == OBJECT) & (F.col("active_flag") == True)).count())

print(f"columns         : {len(cols)}")
print(f"rows            : {rows:,}")
print(f"active mappings : {mapped}")
print()
print(" Â· ".join(cols))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4 Â· why a stage stopped

# COMMAND ----------

errors = spark.sql("""
    SELECT pipeline_run_id, error_class, substr(error_message, 1, 160) AS message, created_at
    FROM insurance.audit.audit_pipeline_error
    WHERE pipeline_run_id LIKE 'DRIFT_%' OR pipeline_run_id LIKE 'TEST_DRIFT%'
    ORDER BY created_at DESC
    LIMIT 5
""")
display(errors)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5 Â· what is not trusted

# COMMAND ----------

classified = spark.sql(f"""
    SELECT column_name, classification, approval_status
    FROM insurance.governance.ctl_data_classification
    WHERE object_id = '{OBJECT}'
    ORDER BY column_name
""")
display(classified)

# COMMAND ----------

# MAGIC %md
# MAGIC ### guard Â· nothing unclassified is exposed

# COMMAND ----------

violations = spark.table("insurance.semantic.ctl_exposure_violations")
display(violations)

# COMMAND ----------

import json

dbutils.notebook.exit(json.dumps({
    "object": OBJECT,
    "events_shown": events.count(),
    "impacts_shown": impacts.count(),
    "silver_columns": len(cols),
    "silver_rows": rows,
    "active_mappings": mapped,
    "errors_shown": errors.count(),
    "classified": classified.count(),
    "exposure_violations": violations.count(),
}))