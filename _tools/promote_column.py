# Databricks notebook source
# MAGIC %md
# MAGIC # promote column
# MAGIC Takes one column from a Gold product to a governed measure, and regenerates the metric view
# MAGIC **from the control tables** â so metadata and views cannot drift.
# MAGIC
# MAGIC Two modes of use:
# MAGIC
# MAGIC | use | how | what it does |
# MAGIC |---|---|---|
# MAGIC | **promote** | set `column_name` + definition + expression | adds one measure, rebuilds the view |
# MAGIC | **sync** | leave `column_name` and `measure_name` empty | rebuilds the view from metadata alone â use after deleting a measure |
# MAGIC
# MAGIC It refuses more than it agrees:
# MAGIC
# MAGIC | guard | why |
# MAGIC |---|---|
# MAGIC | column must exist in the Gold table | silver is not a product |
# MAGIC | column must not be `UNCLASSIFIED` | an untrusted column must not be exposed |
# MAGIC | measure name must not already exist | no silent duplicates |
# MAGIC | the regenerated view may only *gain* the new measure | a generator bug cannot silently reshape a view |
# MAGIC
# MAGIC It never approves anything: the measure is written as `DRAFT`.

# COMMAND ----------

dbutils.widgets.text("column_name", "")
dbutils.widgets.text("domain_id", "POL")
dbutils.widgets.text("measure_name", "")
dbutils.widgets.text("business_definition", "")
dbutils.widgets.text("sql_expression", "")
dbutils.widgets.text("mode", "preview")          # preview | apply

COL = dbutils.widgets.get("column_name").strip()
DOMAIN = dbutils.widgets.get("domain_id").strip().upper()
MEASURE = dbutils.widgets.get("measure_name").strip()
DEFINITION = dbutils.widgets.get("business_definition").strip()
EXPR = dbutils.widgets.get("sql_expression").strip()
MODE = dbutils.widgets.get("mode").strip().lower()

VIEW_FOR = {"POL": "policy_metrics", "CLM": "claim_metrics",
            "CST": "customer_metrics", "FIN": "finance_metrics"}
assert MODE in ("preview", "apply")
assert DOMAIN in VIEW_FOR, f"domain must be one of {list(VIEW_FOR)}"

from pyspark.sql import functions as F
import difflib
import json

SYNC = (not COL) and (not MEASURE)

ent = (spark.table("insurance.semantic.ctl_semantic_entity")
            .filter(F.col("domain_id") == DOMAIN).collect())
if len(ent) != 1:
    raise ValueError(f"expected one entity for domain {DOMAIN}, found {len(ent)}")
ENT = ent[0]
SOURCE = f"{ENT['physical_catalog']}.{ENT['physical_schema']}.{ENT['physical_table']}"
VIEW = f"insurance.semantic.{VIEW_FOR[DOMAIN]}"

print(f"mode       : {'sync' if SYNC else 'promote'}")
print(f"domain     : {DOMAIN} Â· entity {ENT['entity_id']}")
print(f"source     : {SOURCE}")
print(f"view       : {VIEW}")

# COMMAND ----------

# ââ the generator: control tables â view DDL âââââââââââââââââââââââââââââââ
def yaml_expr(e):
    """Quote only when YAML needs it, so generated text matches the existing views."""
    return '"' + e.replace('"', '\\"') + '"' if any(ch in e for ch in ("'", ",", ":", "#")) else e


def load_semantics(extra_measure=None):
    """Order is the order of the control rows, not the alphabet â that is how the views were built."""
    dims = (spark.table("insurance.semantic.ctl_semantic_dimension")
                 .filter(F.col("entity_id") == ENT["entity_id"])
                 .orderBy("dimension_id")
                 .select("dimension_name", "physical_column").collect())
    ms = (spark.table("insurance.semantic.ctl_semantic_measure")
              .filter(F.col("domain_id") == DOMAIN)
              .orderBy("measure_id")
              .select("measure_name", "sql_expression").collect())
    d = [(r["dimension_name"], r["physical_column"]) for r in dims]
    m = [(r["measure_name"], r["sql_expression"]) for r in ms]
    if extra_measure and extra_measure not in m:
        m = m + [extra_measure]
    return d, m


def render(dims, measures):
    cols = [n for n, _ in dims] + [n for n, _ in measures]
    head = [f"CREATE OR REPLACE VIEW {VIEW} ("]
    head += [f"  {c}," for c in cols[:-1]] + [f"  {cols[-1]})"]
    head += ["WITH METRICS", "LANGUAGE YAML", "AS", "$$"]
    dim_block = "\n\n".join(f"  - name: {n}\n    expr: {yaml_expr(e)}" for n, e in dims)
    meas_block = "\n\n".join(f"  - name: {n}\n    expr: {yaml_expr(e)}" for n, e in measures)
    body = (f"version: 1.1\n\nsource: {SOURCE}\n\ndimensions:\n{dim_block}\n\n"
            f"measures:\n{meas_block}")
    return "\n".join(head + [body, "$$"])


def cols_of(ddl):
    inner = ddl.split("(", 1)[1].split(")", 1)[0]
    return [c.strip().rstrip(",") for c in inner.splitlines() if c.strip()]


def yaml_of(ddl):
    parts = ddl.split("$$")
    return parts[1] if len(parts) > 2 else ""


def norm(ddl):
    return ddl.strip().replace("CREATE OR REPLACE VIEW", "CREATE VIEW", 1)


dims_now, measures_now = load_semantics()
current_ddl = spark.sql(f"SHOW CREATE TABLE {VIEW}").collect()[0][0]
same_today = norm(render(dims_now, measures_now)) == norm(current_ddl)
print(f"generator reproduces the current view exactly : {same_today}")
if not same_today and not SYNC:
    raise ValueError("the generator does not reproduce this view â refusing to promote into it. "
                     "Run sync first: leave column_name and measure_name empty.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### sync â rebuild the view from metadata only

# COMMAND ----------

if SYNC:
    new_ddl = render(dims_now, measures_now)
    diff = list(difflib.unified_diff(yaml_of(current_ddl).splitlines(), yaml_of(new_ddl).splitlines(),
                                     lineterm="", n=1))
    removed = [l for l in diff if l.startswith("-") and not l.startswith("---")]
    added = [l for l in diff if l.startswith("+") and not l.startswith("+++")]
    print(f"sync diff: +{len(added)} / -{len(removed)} lines")
    print("\n".join(diff) if diff else "already in sync")
    if MODE == "apply":
        spark.sql(new_ddl)
        print(f"view rebuilt from metadata: {VIEW} Â· {len(spark.table(VIEW).columns)} columns")
    else:
        print("preview only â re-run with mode = apply")
    dbutils.notebook.exit(json.dumps({"mode": "sync", "added": len(added), "removed": len(removed)}))

# COMMAND ----------

# MAGIC %md
# MAGIC ### promote â guards

# COMMAND ----------

print(f"column     : {COL}")
print(f"measure    : {MEASURE or COL.lower()}")

gold_cols = [c.lower() for c in spark.table(SOURCE).columns]
if COL.lower() not in gold_cols:
    raise ValueError(
        f"{COL!r} is not a column of {SOURCE}. Gold is a curated product â carry the column there "
        f"first (add it to the product notebook's FINAL_COLS), run the pipeline, then promote it.")

obj = ENT["physical_table"]
cls = (spark.table("insurance.governance.ctl_data_classification")
            .filter((F.col("object_id") == obj) & (F.lower(F.col("column_name")) == COL.lower()))
            .collect())
classification = cls[0]["classification"] if cls else None
if classification == "UNCLASSIFIED":
    raise ValueError(
        f"{COL!r} is classified UNCLASSIFIED. Classify it (INTERNAL / RESTRICTED_PII) before it can "
        f"be exposed in a metric view.")
if classification is None:
    print(f"NOTE: {COL!r} has no classification row â recommend adding one before approval")

if not MEASURE:
    MEASURE = COL.lower()
if not EXPR:
    EXPR = f"SUM({COL})"
if not DEFINITION:
    raise ValueError("business_definition is required â a measure without a definition is a guess")

existing = (spark.table("insurance.semantic.ctl_semantic_measure")
                 .filter(F.col("domain_id") == DOMAIN)
                 .select("measure_name").collect())
if any(r["measure_name"] == MEASURE for r in existing):
    raise ValueError(f"measure {MEASURE!r} already exists in domain {DOMAIN} â use sync to rebuild the view")

print(f"expression : {EXPR}")
print(f"definition : {DEFINITION}")

# COMMAND ----------

# ââ guard: the view may only gain this measure âââââââââââââââââââââââââââââ
dims_new, measures_new = load_semantics(extra_measure=(MEASURE, EXPR))
new_ddl = render(dims_new, measures_new)

old_cols, new_cols = cols_of(current_ddl), cols_of(new_ddl)
if new_cols != old_cols + [MEASURE]:
    raise ValueError(
        f"column list would change unexpectedly ({len(old_cols)} -> {len(new_cols)}); refusing. "
        f"added: {[c for c in new_cols if c not in old_cols]}, lost: {[c for c in old_cols if c not in new_cols]}. "
        f"If a measure was deleted, run sync first.")

diff = list(difflib.unified_diff(yaml_of(current_ddl).splitlines(), yaml_of(new_ddl).splitlines(),
                                 lineterm="", n=1))
added = [l for l in diff if l.startswith("+") and not l.startswith("+++")]
removed = [l for l in diff if l.startswith("-") and not l.startswith("---")]
print(f"column list: {len(old_cols)} -> {len(new_cols)} (+{MEASURE})")
print(f"yaml diff  : +{len(added)} / -{len(removed)} lines")
if removed:
    raise ValueError(f"generator would rewrite {len(removed)} existing YAML lines â refusing:\n"
                     + "\n".join(diff[:40]))
print("\n".join(diff))

# COMMAND ----------

# MAGIC %md
# MAGIC ### apply

# COMMAND ----------

if MODE != "apply":
    print("preview only â nothing written. Re-run with mode = apply.")
else:
    row = [(f"MEA_{DOMAIN}_{MEASURE.upper()[:32]}", DOMAIN, MEASURE, DEFINITION, EXPR,
            "SUM", None, None, None, "promote_column", "DRAFT")]
    (spark.createDataFrame(row,
        "measure_id string, domain_id string, measure_name string, business_definition string, "
        "sql_expression string, aggregation_type string, format_string string, unit string, "
        "synonyms array<string>, owner string, approval_status string")
     .write.mode("append").saveAsTable("insurance.semantic.ctl_semantic_measure"))

    dims_check, measures_check = load_semantics()
    assert any(n == MEASURE for n, _ in measures_check), "measure did not land in the control table"
    print(f"measure written as DRAFT: {MEASURE}")
    print("NOT published â the view is unchanged. Approve it, then run semantic/publish_views.")

# COMMAND ----------

dbutils.notebook.exit(json.dumps({
    "mode": "promote", "column": COL, "domain": DOMAIN, "measure": MEASURE,
    "in_gold": COL.lower() in gold_cols, "classification": classification,
    "generator_matches_current": same_today,
    "diff_added": len(added), "diff_removed": len(removed),
}))
