# Databricks notebook source
# MAGIC %md
# MAGIC # 03 ÃÂ· Silver transformation
# MAGIC Applies the approved mappings from `ctl_column_mapping` (ÃÂ§4.5). Only the allowlisted
# MAGIC transformation types are executable; anything else fails loudly.
# MAGIC
# MAGIC **Preflight.** A mapped column that no longer exists in the source stops this stage with a
# MAGIC named error and an `audit_pipeline_error` row Ã¢ÂÂ before anything is written. A source column
# MAGIC with no mapping is reported, never silently dropped. A type change is coerced to the
# MAGIC declared contract and reported.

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
from transformation.mapping import build, describe, SchemaMismatch
from transformation.repair import repair

# COMMAND ----------

import json

for _n, _d in (("object_id", "CLAIMS"), ("pipeline_run_id", ""), ("mode", "apply")):
    dbutils.widgets.text(_n, _d)

OBJECT = dbutils.widgets.get("object_id").strip().upper()
RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or rid("RUN")
MODE = dbutils.widgets.get("mode").strip().lower()

cfg = source_context(OBJECT)
started = now()
TASK = "03_silver_transformation"

bronze = spark.table(cfg["target_fqn"])
mappings = (spark.table(f"{CTL}.ctl_column_mapping")
                .filter((F.col("object_id") == OBJECT) & (F.col("active_flag") == F.lit(True)))
                .orderBy("mapping_id").collect())
if not mappings:
    raise ValueError(f"no active column mapping for {OBJECT} Ã¢ÂÂ run 01_source_discovery first")

# COMMAND ----------

# preflight + build, in one place: a missing column never reaches a write
def _active_mappings():
    return (spark.table(f"{CTL}.ctl_column_mapping")
                 .filter((F.col("object_id") == OBJECT) & (F.col("active_flag") == F.lit(True)))
                 .orderBy("mapping_id").collect())


try:
    silver, report = build(bronze, mappings, OBJECT)
except SchemaMismatch as exc:
    # self-heal: a mapping whose column disappeared, where nothing downstream needs that column
    healed = repair(spark, OBJECT, RUN_ID) if MODE == "apply" else {"deactivated": [], "blocked": []}
    if healed["deactivated"]:
        print(f"SELF-HEAL: deactivated {healed['deactivated']} â retrying silver once")
        mappings = _active_mappings()
        try:
            silver, report = build(bronze, mappings, OBJECT)
        except SchemaMismatch as exc2:
            if MODE == "apply":
                audit_task(RUN_ID, TASK, OBJECT, "FAILED", started, error_code=type(exc2).__name__)
                audit_error(RUN_ID, TASK, OBJECT, exc2)
            print(f"PREFLIGHT FAILED after self-heal â {exc2}")
            raise
    else:
        if MODE == "apply":
            audit_task(RUN_ID, TASK, OBJECT, "FAILED", started, error_code=type(exc).__name__)
            audit_error(RUN_ID, TASK, OBJECT, exc)
        if healed["blocked"]:
            print(f"not healed â still referenced downstream: {healed['blocked']}")
        print(f"PREFLIGHT FAILED â {exc}")
        raise

silver = silver.withColumn("_silver_load_timestamp", F.current_timestamp())
target = f"{SLV}.{cfg['target_table']}"
n = silver.count()

print(describe(report))
print(f"{n:,} rows")

# COMMAND ----------

if MODE == "apply":
    write_delta(silver, target, mode="overwrite")
    audit_task(RUN_ID, TASK, OBJECT, "SUCCESS", started)
    print(f"written {target}: {spark.table(target).count():,}")
else:
    print(f"preview: would write {target} ({n:,} rows)")

dbutils.notebook.exit(json.dumps({"rows": n,
                                  "applied": report["applied"],
                                  "unmapped": report["unmapped"],
                                  "coerced": report["coerced"]}))
