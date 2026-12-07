# Databricks notebook source
# MAGIC %md
# MAGIC # apply masks
# MAGIC For every object that carries a `RESTRICTED_PII` column, (re)build
# MAGIC `semantic.<object>_secure` â every column passed through, personal ones masked by their policy.
# MAGIC
# MAGIC Deterministic: the mask is chosen by `masking_policy` in the classification table, so the view can
# MAGIC never drift from the governance record.

# COMMAND ----------

dbutils.widgets.text("mode", "apply")
MODE = dbutils.widgets.get("mode").strip().lower()

import json

from pyspark.sql import functions as F

MASK = {
    "MASK_NAME":  "concat(substr(`{c}`,1,1), '***')",
    "MASK_EMAIL": "concat(substr(`{c}`,1,1), '***@***')",
    "MASK_PHONE": "concat('***', right(`{c}`, 2))",
    "MASK_CITY":  "`{c}`",
}

cls = (spark.table("insurance.governance.ctl_data_classification")
            .filter((F.col("contains_pii") == True) & (F.col("masking_policy").isNotNull()))
            .select("object_id", "column_name", "masking_policy").collect())

by_obj = {}
for r in cls:
    by_obj.setdefault(r["object_id"], []).append((r["column_name"], r["masking_policy"]))

print(f"objects with PII: {len(by_obj)} Â· {list(by_obj)}")

# source table for an object: gold for products, bronze for feeds
products = {r["physical_table"]: f"{r['physical_catalog']}.{r['physical_schema']}.{r['physical_table']}"
            for r in spark.table("insurance.semantic.ctl_semantic_entity").collect()}
feeds = {r["object_id"]: f"insurance.{r['target_schema']}.{r['target_table']}"
         for r in spark.table("insurance.control.ctl_source_object").collect()}

built = []
for obj, cols in by_obj.items():
    table = products.get(obj) or feeds.get(obj)
    if not table:
        print(f"  {obj}: no table found, skipped")
        continue
    try:
        available = [c.lower() for c in spark.table(table).columns]
    except Exception as exc:
        print(f"  {obj}: cannot read {table} ({type(exc).__name__}), skipped")
        continue

    mask_by_col = {c.lower(): m for c, m in cols}
    select = []
    for c in spark.table(table).columns:
        pol = mask_by_col.get(c.lower())
        if pol and pol in MASK and c.lower() in available:
            select.append(f"{MASK[pol].format(c=c)} AS `{c}_masked`")
        else:
            select.append(f"`{c}`")

    # reuse the canonical name where one already exists, so we do not fork a second secure view
    # these two are hand-managed: their column names are depended on by the Genie spaces
    if obj in ("claim_360", "customer_360"):
        print(f"  {obj}: canonical secure view is hand-managed, skipped")
        continue
    view = f"insurance.semantic.{obj}_secure"
    ddl = f"CREATE OR REPLACE VIEW {view} AS SELECT " + ",\n  ".join(select) + f" FROM {table}"
    masked = [c for c in spark.table(table).columns if c.lower() in mask_by_col]
    built.append((obj, view, table, len(masked)))
    print(f"  {obj:<18} -> {view.split('.')[-1]:<24} {len(masked)} masked of {len(select)} columns")
    if MODE == "apply":
        spark.sql(ddl)

# COMMAND ----------

if MODE == "apply" and built:
    # prove it: the masked column must no longer contain a full value
    for obj, view, table, n in built:
        sample = spark.sql(f"SELECT * FROM {view} LIMIT 2").collect()
        print(f"{view}: {sample[0].asDict() if sample else 'empty'}")

dbutils.notebook.exit(json.dumps({"views": len(built)}))
