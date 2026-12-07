# Databricks notebook source
# MAGIC %md
# MAGIC # 02 ÃÂ· Bronze ingestion
# MAGIC Reads the registered source object and lands it in `insurance.bronze.<target_table>` with the four
# MAGIC technical lineage columns from ÃÂ§4.3, then reconciles source and target counts.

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

for _n, _d in (("object_id", "CLAIMS"), ("pipeline_run_id", ""), ("mode", "apply")):
    dbutils.widgets.text(_n, _d)

OBJECT = dbutils.widgets.get("object_id").strip().upper()
RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or rid("RUN")
MODE = dbutils.widgets.get("mode").strip().lower()

cfg = source_context(OBJECT)
started = now()

KIND = (cfg.get("source_kind") or "FILE").upper()
if KIND == "TABLE":
    raw = spark.table(cfg["source_fqn"])
else:
    raw = (spark.read.option("header", True).option("inferSchema", True)
                .option("mode", "FAILFAST").csv(cfg["source_path"]))

bronze_df = (raw
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_source_system", F.lit(cfg["source_id"]))
    .withColumn("_source_object", F.lit(cfg["source_object"]))
    .withColumn("_pipeline_run_id", F.lit(RUN_ID)))

src_count = bronze_df.count()
print(f"read {src_count:,} rows from {cfg.get('source_fqn') or cfg['source_path']}")

if MODE == "apply":
    write_delta(bronze_df, cfg["target_fqn"], mode="overwrite")
    tgt_count = spark.table(cfg["target_fqn"]).count()
    status = audit_recon(RUN_ID, OBJECT, src_count, tgt_count)
    audit_task(RUN_ID, "02_bronze_ingestion", OBJECT, "SUCCESS", started)
    print(f"written {cfg['target_fqn']}: {tgt_count:,} rows ÃÂ· reconciliation {status}")
else:
    print(f"preview: would write {cfg['target_fqn']} ({src_count:,} rows)")
