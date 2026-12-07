# Databricks notebook source
# MAGIC %md
# MAGIC # llm repair â fixes that do not change what the system means
# MAGIC Reads the most recent pipeline errors and asks the model for **one** repair, chosen from a closed
# MAGIC set of state-preserving actions. The model chooses; the validators decide.
# MAGIC
# MAGIC | action | allowed when | validator |
# MAGIC |---|---|---|
# MAGIC | `repoint_mapping` | a mapped column vanished and another bronze column exists with a close name | target exists, is unmapped, old column absent |
# MAGIC | `deactivate_mapping` | the column is gone and nothing downstream uses it | no gold column, no measure |
# MAGIC | `retype_mapping` | declared type no longer matches the source | new type == actual type |
# MAGIC | `retry` | transient / unknown | nothing to change |
# MAGIC | `escalate` | anything touching meaning, data values, or approvals | â |
# MAGIC
# MAGIC It never edits a measure, a gold column, a classification or an approval. Wrong guesses are refused
# MAGIC and left as `ESCALATED` with the model's reasoning attached.

# COMMAND ----------

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")

dbutils.widgets.text("mode", "apply")
dbutils.widgets.text("max_calls", "2")

MODE = dbutils.widgets.get("mode").strip().lower()
MAXC = int(dbutils.widgets.get("max_calls") or "2")

import json
import re
import uuid

from pyspark.sql import functions as F

from common.config import AUD, CTL
from semantic.draft import budget_ok, model_for

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CTL}.ctl_llm_repair (
      repair_id STRING, run_id STRING, object_id STRING, action STRING, target STRING,
      rationale STRING, confidence DOUBLE, outcome STRING, detail STRING,
      tokens LONG, cost DOUBLE, created_at TIMESTAMP
    ) USING DELTA
""")

SYSTEM = (
    "You repair a data pipeline without changing its meaning. Reply with JSON only.\n"
    "Choose exactly one action from: repoint_mapping, deactivate_mapping, retype_mapping, retry, escalate.\n"
    "Schema: {\"action\":..., \"mapping_id\":..., \"to\":..., \"why\":..., \"confidence\":0-1}.\n"
    "Rules: repoint_mapping only to a column in available_columns that is not already mapped; "
    "deactivate_mapping only when the column is absent and unreferenced; retype_mapping only to the actual type; "
    "retry only when the error is transient; escalate for anything else, including any change to a measure, "
    "a product column, a classification or an approval. Never invent identifiers."
)

errors = (spark.table(f"{AUD}.audit_pipeline_error")
               .orderBy(F.col("created_at").desc()).limit(5).collect())

print(f"recent errors: {len(errors)}")

# COMMAND ----------

def context_for(object_id):
    tgt = (spark.table(f"{CTL}.ctl_source_object")
                .filter(F.col("object_id") == object_id)
                .select("target_schema", "target_table").collect())
    if not tgt:
        return None
    table = f"insurance.{tgt[0]['target_schema']}.{tgt[0]['target_table']}"
    try:
        cols = [(c.name, c.dataType.simpleString().lower()) for c in spark.table(table).schema.fields]
    except Exception:
        cols = []
    maps = (spark.table(f"{CTL}.ctl_column_mapping")
                 .filter((F.col("object_id") == object_id) & (F.col("active_flag") == True))
                 .select("mapping_id", "source_column", "target_column", "source_datatype").collect())
    present = {c for c, _ in cols}
    missing = [m.asDict() for m in maps if (m["source_column"] or "") not in present]
    unmapped = [c for c in present if c not in {m["source_column"] for m in maps} and not c.startswith("_")]
    return {"table": table, "columns": cols, "missing": missing, "unmapped": unmapped}


def referenced_downstream(column):
    gold = spark.sql(f"""SELECT COUNT(*) FROM insurance.information_schema.columns
                         WHERE table_schema='gold' AND lower(column_name)='{column.lower()}'""").collect()[0][0]
    meas = spark.sql(f"""SELECT COUNT(*) FROM insurance.semantic.ctl_semantic_measure
                         WHERE contains(lower(sql_expression), '{column.lower()}')""").collect()[0][0]
    return (gold + meas) > 0


def ask(error, ctx):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.serving import ChatMessage, ChatMessageRole
    payload = {
        "error": (error["error_message"] or "")[:600],
        "object": error["object_id"],
        "missing_mappings": ctx["missing"][:6],
        "available_columns": [c for c, _ in ctx["columns"]][:60],
        "unmapped_columns": ctx["unmapped"][:20],
        "column_types": dict(ctx["columns"]),
    }
    resp = WorkspaceClient().serving_endpoints.query(
        name=model_for(spark),
        messages=[ChatMessage(role=ChatMessageRole.SYSTEM, content=SYSTEM),
                  ChatMessage(role=ChatMessageRole.USER, content=json.dumps(payload))],
        max_tokens=350, temperature=0.0)
    text = re.sub(r"^```(json)?|```$", "", resp.choices[0].message.content.strip(), flags=re.M).strip()
    out = json.loads(text)
    usage = resp.usage
    tokens = (usage.prompt_tokens or 0) + (usage.completion_tokens or 0) if usage else 0
    return out, tokens, round(tokens * 0.0000367, 4)


def validate(proposal, ctx):
    a = proposal.get("action")
    mid = proposal.get("mapping_id")
    by_id = {m["mapping_id"]: m for m in ctx["missing"]}
    if a == "retry":
        return True, "retry"
    if a == "escalate":
        return False, "escalate"
    if a == "repoint_mapping":
        m = by_id.get(mid)
        if not m:
            return False, "mapping_id is not one of the missing mappings"
        to = (proposal.get("to") or "").strip()
        if to not in [c for c, _ in ctx["columns"]]:
            return False, f"target {to!r} does not exist"
        already = {x["source_column"] for x in ctx["missing"] if x["mapping_id"] != mid}
        if to in already:
            return False, f"{to} is already mapped by another row"
        return True, to
    if a == "deactivate_mapping":
        m = by_id.get(mid)
        if not m:
            return False, "mapping_id is not one of the missing mappings"
        if referenced_downstream(m["source_column"] or ""):
            return False, f"{m['source_column']} is referenced downstream"
        return True, mid
    if a == "retype_mapping":
        m = by_id.get(mid)
        if not m:
            return False, "mapping_id is not one of the missing mappings"
        actual = dict(ctx["columns"]).get(m["source_column"])
        if proposal.get("to") != actual:
            return False, f"declared fix {proposal.get('to')!r} != actual {actual!r}"
        return True, actual
    return False, f"unknown action {a!r}"

# COMMAND ----------

results, calls = [], 0

for e in errors:
    if calls >= MAXC:
        break
    ctx = context_for(e["object_id"]) if e["object_id"] else None
    if not ctx or not ctx["missing"]:
        continue
    if not budget_ok(spark):
        print("budget blocked; stopping")
        break

    proposal, tokens, cost = ask(e, ctx)
    calls += 1
    ok, target = validate(proposal, ctx)
    action = proposal.get("action")
    outcome = "ESCALATED"

    if ok and action == "repoint_mapping":
        spark.sql(f"""UPDATE {CTL}.ctl_column_mapping
                      SET source_column = '{target}', target_column = '{target}'
                      WHERE mapping_id = '{proposal['mapping_id']}'""")
        outcome = "APPLIED"
    elif ok and action == "deactivate_mapping":
        spark.sql(f"UPDATE {CTL}.ctl_column_mapping SET active_flag=false WHERE mapping_id='{target}'")
        outcome = "APPLIED"
    elif ok and action == "retry":
        outcome = "NO_OP"

    detail = f"{target} â {proposal.get('why', '')[:180]}" if ok else str(target)
    results.append((f"LLM_{uuid.uuid4().hex[:8].upper()}", e["pipeline_run_id"], e["object_id"],
                    action or "none", proposal.get("mapping_id") or proposal.get("to"),
                    proposal.get("why", "")[:400], float(proposal.get("confidence") or 0),
                    outcome, detail[:400], tokens, cost))
    print(f"  {outcome:<9} {action:<18} {e['object_id']}: {detail[:90]}")

# COMMAND ----------

if MODE == "apply" and results:
    (spark.createDataFrame(results,
        "repair_id string, run_id string, object_id string, action string, target string, "
        "rationale string, confidence double, outcome string, detail string, tokens long, cost double")
     .withColumn("created_at", F.current_timestamp())
     .write.mode("append").saveAsTable(f"{CTL}.ctl_llm_repair"))

print(f"{len(results)} proposal(s); applied: {sum(1 for r in results if r[7] == 'APPLIED')}")
display(spark.table(f"{CTL}.ctl_llm_repair").orderBy(F.col("created_at").desc()).limit(10))
