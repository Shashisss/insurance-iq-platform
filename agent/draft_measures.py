# Databricks notebook source
# MAGIC %md
# MAGIC # draft measures â after gold
# MAGIC Runs after the products exist, because a measure can only point at a real column.
# MAGIC
# MAGIC For each numeric gold column that no measure references, it makes **one** model call and writes a
# MAGIC `DRAFT` measure. It never approves, never publishes, and skips anything still `PENDING` in
# MAGIC `control.ctl_gold_column` â drafting over a column a person has not accepted would be backwards.

# COMMAND ----------

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")

dbutils.widgets.text("mode", "apply")
dbutils.widgets.text("max_columns", "3")

MODE = dbutils.widgets.get("mode").strip().lower()
MAXC = int(dbutils.widgets.get("max_columns").strip() or 3)

import json
import uuid

from pyspark.sql import functions as F

from semantic.draft import draft_for

CTL = "insurance.control"
SEM = "insurance.semantic"
CAT = "insurance"

NUMERIC = ("int", "bigint", "double", "float", "decimal")
SKIP_SUFFIX = ("_id", "_no", "_ref")

# COMMAND ----------

entities = (spark.table(f"{SEM}.ctl_semantic_entity")
                 .select("entity_id", "domain_id", "physical_schema", "physical_table").collect())

measures = (spark.table(f"{SEM}.ctl_semantic_measure")
                 .select("measure_id", "measure_name", F.lower("sql_expression").alias("expr")).collect())
names = [m["measure_name"] for m in measures]
exprs = [m["expr"] or "" for m in measures]

pending = {(r["product_id"], r["column_name"]) for r in
           spark.table(f"{CTL}.ctl_gold_column").filter(F.col("status") == "PENDING")
                .select("product_id", "column_name").collect()}

used_ids = {m["measure_id"] for m in measures}

candidates = []
for e in entities:
    table = f"{CAT}.{e['physical_schema']}.{e['physical_table']}"
    try:
        cols = [(f.name, f.dataType.simpleString().lower()) for f in spark.table(table).schema.fields]
    except Exception:
        continue
    for col, dtype in cols:
        if col.startswith("_") or not dtype.startswith(NUMERIC):
            continue
        if col.endswith(SKIP_SUFFIX):
            continue
        if (e["physical_table"], col) in pending:
            continue
        if any(col.lower() in expr for expr in exprs):
            continue
        mid = f"MEA_{e['domain_id']}_{col[:24].upper()}"
        if mid in used_ids:
            continue
        candidates.append((e["domain_id"], table, col, dtype, mid))

print(f"candidates: {len(candidates)} (cap {MAXC})")
for c in candidates[:10]:
    print(f"  {c[0]:4} {c[2]:<28} {c[3]}")

# COMMAND ----------

rows, calls, log_rows = [], [], []

for domain, table, col, dtype, mid in candidates[:MAXC]:
    res = draft_for(spark, col, table, domain, names, exprs)
    calls.append((domain, col, res))
    if res.get("skipped"):
        print(f"skip {col}: {res.get('reason')}")
        continue

    rows.append((mid, domain, res["name"], res["definition"] or f"Proposed from {table}.{col}",
                 res["expression"], res["aggregation"], "#,##0.00", None, None,
                 "agent: draft_measures", "DRAFT"))
    names.append(res["name"])
    exprs.append(res["expression"].lower())
    used_ids.add(mid)
    log_rows.append((f"RUN_{uuid.uuid4().hex[:8].upper()}", "AGENT_MEASURE_DRAFT",
                     "draft a measure for new numeric gold columns", "SUCCEEDED",
                     json.dumps({"table": table, "column": col}),
                     json.dumps({"measure_id": mid, "name": res["name"], "expression": res["expression"],
                                 "cost_usd": res.get("cost", 0)}),
                     res.get("model"), res.get("tokens", 0), 0))
    print(f"drafted {mid} = {res['expression']} ({res['tokens']} tokens, ${res['cost']})")

# COMMAND ----------

if MODE == "apply" and rows:
    (spark.createDataFrame(rows,
        "measure_id string, domain_id string, measure_name string, business_definition string, "
        "sql_expression string, aggregation_type string, format_string string, unit string, "
        "synonyms array<string>, owner string, approval_status string")
     .write.mode("append").saveAsTable(f"{SEM}.ctl_semantic_measure"))

    if log_rows:
        (spark.createDataFrame(log_rows,
            "agent_run_id string, agent_id string, business_request string, execution_status string, "
            "input_payload string, output_payload string, model_endpoint string, token_usage long, "
            "execution_duration long")
         .withColumn("started_at", F.current_timestamp())
         .withColumn("completed_at", F.current_timestamp())
         .write.mode("append").saveAsTable(f"{CTL}.ctl_agent_execution_log"))

print(f"drafted {len(rows)} measure(s); nothing approved, nothing published")

# COMMAND ----------

display(spark.table(f"{SEM}.ctl_semantic_measure")
        .filter(F.col("approval_status") == "DRAFT")
        .orderBy(F.col("measure_id")))
