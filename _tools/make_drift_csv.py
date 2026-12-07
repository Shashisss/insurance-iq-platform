# Databricks notebook source
# MAGIC %md
# MAGIC # tool Â· drifted source fixture
# MAGIC Writes a copy of the claims source to a volume so schema drift can be exercised without
# MAGIC touching the registered production object.
# MAGIC
# MAGIC * `v1` â the same 14 columns as today (baseline)
# MAGIC * `v2` â the same, plus `customer_email` (looks like PII) and `recovery_amount` (numeric)
# MAGIC * `v3` â v2 with `adjuster_id` removed (a destructive change)
# MAGIC
# MAGIC Not part of the pipeline. Run it, then run discovery/bronze/silver against `CLAIMS_DRIFT`.

# COMMAND ----------

dbutils.widgets.text("version", "v2")
dbutils.widgets.text("extra", "")
dbutils.widgets.text("path", "/Volumes/insurance/bronze/landing/claims_drift")

version = dbutils.widgets.get("version").strip().lower()
extra = dbutils.widgets.get("extra").strip()
if extra == "-":          # a lone dash means "no extra columns"
    extra = ""
path = dbutils.widgets.get("path").strip()
assert version in ("v1", "v2", "v3"), "version must be v1, v2 or v3"

import re
from pyspark.sql import functions as F

NUMERIC_HINT = re.compile(r".*(amount|count|score|total|value|premium|cost)$", re.I)

src = spark.table("insurance.bronze.claim")
base = src.select([c for c in src.columns if not c.startswith("_")])

if version in ("v2", "v3"):
    base = (base
            .withColumn("customer_email",
                        F.concat(F.lit("cust"), F.col("customer_id"), F.lit("@example.com")))
            .withColumn("recovery_amount",
                        F.round(F.coalesce(F.col("approved_amount") * 0.1, F.lit(0.0)), 2)))

# `extra` is the lever for a self-test: type a column name, run, watch what the pipeline does.
for name in [x.strip() for x in extra.split(",") if x.strip()]:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"not a usable column name: {name!r}")
    if NUMERIC_HINT.match(name):
        base = base.withColumn(name, F.coalesce(F.col("approved_amount") * 0.25, F.lit(0.0)))
    else:
        base = base.withColumn(name, F.lit("test"))

if version == "v3":
    base = base.drop("adjuster_id")

base.write.mode("overwrite").option("header", True).csv(path)

print(f"wrote {version}{' + ' + extra if extra else ''}: {base.count():,} rows, {len(base.columns)} columns")
print(", ".join(base.columns))
dbutils.notebook.exit(f"{version}:{len(base.columns)}")
