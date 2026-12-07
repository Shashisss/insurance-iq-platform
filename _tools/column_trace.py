# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # column trace
# MAGIC One column, its whole journey â instead of scrolling six tables.
# MAGIC
# MAGIC Set `column_name` and Run all. Nothing is written.

# COMMAND ----------

dbutils.widgets.text("object_id", "CLAIMS_DRIFT")
dbutils.widgets.text("column_name", "claimant_test_col_add")

OBJECT = dbutils.widgets.get("object_id").strip().upper()
COL = dbutils.widgets.get("column_name").strip()

from pyspark.sql import functions as F
import json

cfg = (spark.table("insurance.control.ctl_source_object")
            .filter(F.col("object_id") == OBJECT)
            .select("target_schema", "target_table").collect())
if not cfg:
    raise ValueError(f"unknown object_id {OBJECT!r}")
TARGET = cfg[0]["target_table"]
BRONZE = f"insurance.bronze.{TARGET}"
SILVER = f"insurance.silver.{TARGET}"

print(f"tracing {COL!r} through {OBJECT}  â  {BRONZE}  â  {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### the six places it can appear

# COMMAND ----------

events = spark.sql(f"""
    SELECT event_type, previous_data_type, current_data_type, approval_status, is_initial_load, detected_at
    FROM insurance.control.ctl_source_schema_history
    WHERE object_id = '{OBJECT}' AND column_name = '{COL}'
    ORDER BY detected_at
""")

mapping = spark.sql(f"""
    SELECT mapping_id, transformation_type, source_datatype, target_datatype, active_flag
    FROM insurance.control.ctl_column_mapping
    WHERE object_id = '{OBJECT}' AND source_column = '{COL}'
""")

classified = spark.sql(f"""
    SELECT classification, contains_pii, approval_status
    FROM insurance.governance.ctl_data_classification
    WHERE object_id = '{OBJECT}' AND column_name = '{COL}'
""")

impact = spark.sql(f"""
    SELECT event_type, impact_type, approval_status, recommendation, detected_at
    FROM insurance.control.ctl_semantic_impact
    WHERE object_id = '{OBJECT}' AND column_name = '{COL}'
    ORDER BY detected_at
""")

bronze_df = spark.table(BRONZE)
silver_df = spark.table(SILVER)
in_bronze = COL in bronze_df.columns
in_silver = COL in silver_df.columns

# is it referenced anywhere in the semantic layer?
sem = spark.sql(f"""
    SELECT 'MEASURE' AS kind, measure_id AS name
    FROM insurance.semantic.ctl_semantic_measure
    WHERE contains(lower(sql_expression), '{COL.lower()}')
    UNION ALL
    SELECT 'DIMENSION', dimension_name
    FROM insurance.semantic.ctl_semantic_dimension
    WHERE contains(lower(physical_column), '{COL.lower()}')
""")

# COMMAND ----------

def one(df):
    rows = df.collect()
    return rows[0] if rows else None

ev, mp, cl, im, sx = one(events), one(mapping), one(classified), one(impact), one(sem)

summary = [
    ("1 Â· source event",
     "yes" if ev else "no",
     f"{ev['event_type']} Â· {ev['current_data_type'] or ev['previous_data_type']} Â· {ev['approval_status']}" if ev else "never seen in the source"),
    ("2 Â· mapping",
     "yes" if mp else "no",
     f"{mp['mapping_id']} Â· {mp['transformation_type']} Â· active={mp['active_flag']}" if mp else "no mapping row"),
    ("3 Â· bronze",
     "yes" if in_bronze else "no",
     f"{bronze_df.count():,} rows" if in_bronze else "column absent"),
    ("4 Â· silver",
     "yes" if in_silver else "no",
     f"{silver_df.count():,} rows Â· {len(silver_df.columns)} columns total" if in_silver else "column absent"),
    ("5 Â· classification",
     "yes" if cl else "no",
     f"{cl['classification']} Â· {cl['approval_status']}" if cl else "not classified"),
    ("6 Â· agent verdict",
     "yes" if im else "no",
     f"{im['impact_type']} Â· {im['approval_status']}" if im else "not reported"),
    ("7 Â· semantic exposure",
     "yes" if sx else "no",
     f"{sx['kind']} {sx['name']}" if sx else "referenced by no measure or dimension"),
]

if in_bronze:
    nulls_b = bronze_df.filter(F.col(COL).isNull()).count()
    summary[2] = ("3 Â· bronze", "yes", f"{bronze_df.count():,} rows Â· {nulls_b:,} null")
if in_silver:
    nulls_s = silver_df.filter(F.col(COL).isNull()).count()
    summary[3] = ("4 Â· silver", "yes", f"{silver_df.count():,} rows Â· {nulls_s:,} null Â· {len(silver_df.columns)} columns")

display(spark.createDataFrame(summary, "stage string, present string, detail string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1 Â· source event

# COMMAND ----------

display(events)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2 Â· mapping

# COMMAND ----------

display(mapping)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3â4 Â· the data itself

# COMMAND ----------

if in_silver:
    display(silver_df.select(COL).limit(5))
    print(f"distinct values: {silver_df.select(COL).distinct().count()}")
else:
    print("not present in silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5 Â· classification

# COMMAND ----------

display(classified)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6 Â· agent verdict

# COMMAND ----------

display(impact)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7 Â· semantic exposure

# COMMAND ----------

display(sem)

# COMMAND ----------

dbutils.notebook.exit(json.dumps({
    "column": COL,
    "source_event": bool(ev),
    "mapping": bool(mp),
    "in_bronze": in_bronze,
    "in_silver": in_silver,
    "classified": bool(cl),
    "agent_verdict": bool(im),
    "semantic_refs": sem.count(),
    "silver_columns": len(silver_df.columns),
}))