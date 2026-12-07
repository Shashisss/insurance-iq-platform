# Databricks notebook source
# MAGIC %md
# MAGIC # Finance 360 â premium block
# MAGIC One row per **policy Ã accounting period Ã currency**. Premium written, refunds and net written,
# MAGIC built entirely from the gold registry â this notebook contains no product SQL.

# COMMAND ----------

import sys
import json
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
from gold.publisher import *

# COMMAND ----------

for _n, _d in (("pipeline_run_id", ""), ("mode", "apply"), ("product_id", "FINANCE_360")):
    dbutils.widgets.text(_n, _d)

RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or rid("RUN")
MODE = dbutils.widgets.get("mode").strip().lower()
PRODUCT = dbutils.widgets.get("product_id").strip()
started = now()

spec = load_product(PRODUCT)
print(f"product  : {PRODUCT}")
print(f"target   : {spec['product']['target_table']}")
print(f"grain    : {spec['product']['grain_columns']}")
print(f"columns  : {len(spec['columns'])}")

# COMMAND ----------

df = build_frame(spec, RUN_ID)
rows = validate_grain(df, spec)
print(f"grain ok : {rows:,} rows")
target = publish(df, spec, MODE)

if MODE == "apply":
    audit_task(RUN_ID, "finance_360", "FINANCE_360", "SUCCESS", started)
    print(f"written  : {target}")

# COMMAND ----------

if MODE == "apply":
    spark.sql(f"""
        SELECT accounting_period,
               COUNT(DISTINCT policy_id)                      AS policies,
               SUM(premium_transaction_count)                 AS txns,
               ROUND(SUM(written_premium_transaction_amount),0) AS written,
               ROUND(SUM(refund_amount),0)                    AS refunds,
               ROUND(SUM(net_written_premium),0)              AS net
        FROM {target}
        GROUP BY accounting_period ORDER BY accounting_period
        LIMIT 12
    """).show(truncate=False)

    spark.sql(f"""
        SELECT COUNT(*) cols FROM insurance.information_schema.columns
        WHERE table_schema='gold' AND table_name='finance_360'
    """).show()

dbutils.notebook.exit(json.dumps({"product": PRODUCT, "rows": rows, "mode": MODE}))
