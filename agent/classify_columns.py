# Databricks notebook source
# MAGIC %md
# MAGIC # classify columns
# MAGIC Profiles the values of every `UNCLASSIFIED` column and proposes a classification ÃÂ¢ÃÂÃÂ not by name,
# MAGIC by what is actually in the cells.
# MAGIC
# MAGIC | evidence | verdict |
# MAGIC |---|---|
# MAGIC | ÃÂ¢ÃÂÃÂ¥80% of sampled values match an email | `RESTRICTED_PII`, mask `MASK_EMAIL` |
# MAGIC | ÃÂ¢ÃÂÃÂ¥80% match a phone shape | `RESTRICTED_PII`, mask `MASK_PHONE` |
# MAGIC | numeric / date / boolean | `INTERNAL` |
# MAGIC | a name-shaped column | stays `UNCLASSIFIED` ÃÂ¢ÃÂÃÂ too weak to call |
# MAGIC
# MAGIC It never approves. High-confidence calls are written `PENDING`; a person confirms them.

# COMMAND ----------

dbutils.widgets.text("object_id", "")
dbutils.widgets.text("mode", "apply")
OBJECT = dbutils.widgets.get("object_id").strip().upper()
MODE = dbutils.widgets.get("mode").strip().lower()

import json
import re

from pyspark.sql import functions as F

EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$")
PHONE = re.compile(r"^\+?[\d][\d\s\-\(\)]{7,}$")
NAMEISH = re.compile(r"^[A-Z][A-Za-z'\-]+(\s[A-Z][A-Za-z'\-]+){0,2}$")

# ÃÂ¢ÃÂÃÂÃÂ¢ÃÂÃÂ which columns are still unclassified, and where does the data live?
rows = spark.sql(f"""
    SELECT c.object_id, c.column_name
    FROM insurance.governance.ctl_data_classification c
    WHERE c.classification = 'UNCLASSIFIED'
      {"AND c.object_id = '" + OBJECT + "'" if OBJECT else ""}
""").collect()

targets = {r["object_id"]: (r["target_schema"], r["target_table"]) for r in
           spark.table("insurance.control.ctl_source_object")
                .select("object_id", "target_schema", "target_table").collect()}

print(f"unclassified columns: {len(rows)}")

# COMMAND ----------

def profile(table, column):
    """Sample the values and return the evidence, not an opinion."""
    try:
        vals = [r[0] for r in spark.sql(
            f"SELECT `{column}` FROM {table} WHERE `{column}` IS NOT NULL LIMIT 200").collect()]
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {str(exc)[:120]}"}
    n = len(vals)
    if n == 0:
        return {"n": 0, "email": 0.0, "phone": 0.0, "name": 0.0, "sample": []}
    s = [str(v).strip() for v in vals]
    return {"n": n,
            "email": sum(1 for v in s if EMAIL.match(v)) / n,
            "phone": sum(1 for v in s if PHONE.match(v)) / n,
            "name": sum(1 for v in s if NAMEISH.match(v) and " " in v.strip()) / n,
            "sample": s[:3]}


def decide(stats, dtype):
    if "error" in stats:
        return ("UNCLASSIFIED", False, None, 0.0, "column not readable ÃÂ¢ÃÂÃÂ left for a person")
    if stats.get("n", 0) == 0:
        return ("UNCLASSIFIED", False, None, 0.0, "no values to judge")
    # a date or a number is not a phone number, whatever the string looks like
    if dtype.startswith(("int", "bigint", "double", "decimal", "float", "boolean", "date", "timestamp")):
        return ("INTERNAL", False, None, 0.8, f"{dtype} with no personal pattern")
    if stats["email"] >= 0.8:
        return ("RESTRICTED_PII", True, "MASK_EMAIL", round(stats["email"], 2), "most values look like email addresses")
    if stats["phone"] >= 0.8:
        return ("RESTRICTED_PII", True, "MASK_PHONE", round(stats["phone"], 2), "most values look like phone numbers")
    if stats["name"] >= 0.9:
        return ("UNCLASSIFIED", False, None, 0.3, "name-shaped, but a name is not proof")
    if dtype.startswith(("int", "bigint", "double", "decimal", "float", "boolean", "date", "timestamp")):
        return ("INTERNAL", False, None, 0.8, f"{dtype} with no personal pattern")
    return ("INTERNAL", False, None, 0.6, "text with no personal pattern")

# COMMAND ----------

results = []
for r in rows:
    obj, col = r["object_id"], r["column_name"]
    tgt = targets.get(obj)
    if not tgt:
        continue
    table = f"insurance.{tgt[0]}.{tgt[1]}"
    try:
        dtype = dict(spark.table(table).dtypes).get(col, "string")
    except Exception:
        dtype = "string"

    stats = profile(table, col)
    cls, pii, mask, conf, why = decide(stats, dtype)
    results.append((obj, col, cls, pii, mask, conf, why, stats))
    print(f"  {obj}.{col:<24} {cls:<14} mask={str(mask):<10} conf={conf}  {why}")

# COMMAND ----------

if MODE == "apply" and results:
    spark.sql("""
        CREATE TABLE IF NOT EXISTS insurance.governance.ctl_classification_evidence (
          object_id STRING, column_name STRING, classification STRING, contains_pii BOOLEAN,
          masking_policy STRING, confidence DOUBLE, rationale STRING, sample STRING, profiled_at TIMESTAMP
        ) USING DELTA
    """)
    ev = [(o, c, cls, pii, mask, conf, why, json.dumps(s.get("sample", []))[:300]) for
          (o, c, cls, pii, mask, conf, why, s) in results]
    (spark.createDataFrame(ev,
        "object_id string, column_name string, classification string, contains_pii boolean, "
        "masking_policy string, confidence double, rationale string, sample string")
     .withColumn("profiled_at", F.current_timestamp())
     .write.mode("append").saveAsTable("insurance.governance.ctl_classification_evidence"))

    # only the confident calls are written; the rest stay UNCLASSIFIED
    for (o, c, cls, pii, mask, conf, why, s) in results:
        if cls == "UNCLASSIFIED":
            continue
        spark.sql(f"""
            UPDATE insurance.governance.ctl_data_classification
               SET classification = '{cls}', contains_pii = {str(pii).lower()},
                   masking_policy = {("'" + mask + "'") if mask else "NULL"},
                   approval_status = 'PENDING'
             WHERE object_id = '{o}' AND column_name = '{c}'
        """)
    print(f"updated {sum(1 for r in results if r[2] != 'UNCLASSIFIED')} classifications")

# COMMAND ----------

summary = {}
for (o, c, cls, *_rest) in results:
    summary[cls] = summary.get(cls, 0) + 1
print(json.dumps(summary))
dbutils.notebook.exit(json.dumps({"profiled": len(results), "by_class": summary}))
