# Databricks notebook source
# MAGIC %md
# MAGIC # schema drift agent
# MAGIC Reads the schema events `01_source_discovery` wrote, decides what each one means, and files a
# MAGIC report. It **does not heal** â discovery already adopted the safe majority.
# MAGIC
# MAGIC Two layers of judgement:
# MAGIC
# MAGIC | layer | how |
# MAGIC |---|---|
# MAGIC | **classification** | deterministic â rules over name and type. Same input, same verdict, always |
# MAGIC | **measure drafting** | one model call, only when a numeric column looks like a measure. Output is a `DRAFT` row; a person still approves it |
# MAGIC
# MAGIC The model never decides a verdict, never edits a view, and never approves anything. Every call is
# MAGIC logged with tokens and cost in `ctl_agent_execution_log`.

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
from audit.writer import *

# COMMAND ----------

import json
import re

for _n, _d in (("object_id", ""), ("pipeline_run_id", ""), ("mode", "apply"), ("use_llm", "true")):
    dbutils.widgets.text(_n, _d)

OBJECT = dbutils.widgets.get("object_id").strip().upper()
RUN_ID = dbutils.widgets.get("pipeline_run_id").strip() or rid("RUN")
MODE = dbutils.widgets.get("mode").strip().lower()
USE_LLM = dbutils.widgets.get("use_llm").strip().lower() in ("true", "1", "yes")

started = now()
TASK = "schema_drift_agent"
AGENT = "AGENT_SCHEMA_DRIFT"

PII_HINTS = ("name", "email", "phone", "mobile", "address", "ssn", "dob", "birth",
             "passport", "licence", "license", "account", "card", "iban", "tax_id")
NUMERIC = ("int", "bigint", "long", "double", "float", "decimal", "short")

reg = spark.table(f"{CTL}.ctl_agent_registry").filter(F.col("agent_id") == AGENT).collect()
MODEL = reg[0]["model_endpoint"] if reg else None

# COMMAND ----------

events = spark.table(f"{CTL}.ctl_source_schema_history")
filed = spark.table(f"{CTL}.ctl_semantic_impact").select("schema_event_id")

todo = events.join(filed, "schema_event_id", "left_anti")
# an object's first load is not drift: those events are the schema arriving, not changing
todo = todo.filter(F.col("is_initial_load").isNull() | (F.col("is_initial_load") == F.lit(False)))
if OBJECT:
    todo = todo.filter(F.col("object_id") == OBJECT)

pending = todo.orderBy(F.col("detected_at").desc()).collect()
print(f"unreported schema events: {len(pending)}  Â·  model: {MODEL if USE_LLM else '(off)'}")

measures = [(r["measure_id"], r["measure_name"], (r["sql_expression"] or "").lower())
            for r in spark.table(f"{CATALOG}.semantic.ctl_semantic_measure")
                        .select("measure_id", "measure_name", "sql_expression").collect()]
entities = {(r["physical_schema"], r["physical_table"]): (r["entity_id"], r["domain_id"])
            for r in spark.table(f"{CATALOG}.semantic.ctl_semantic_entity")
                        .select("physical_schema", "physical_table", "entity_id", "domain_id").collect()}

# COMMAND ----------

def decide(e):
    """(impact_type, recommendation) â deterministic, no model."""
    col = (e["column_name"] or "").lower()
    typ = (e["current_data_type"] or e["previous_data_type"] or "").lower()

    if e["event_type"] == "DROP":
        return ("BREAKING", f"{e['column_name']} disappeared. Its mapping is still active, so silver will "
                f"stop with SchemaMismatch. Restore the column, or deactivate the mapping.")
    if e["event_type"] == "RENAME_SUSPECT":
        return ("BREAKING", f"{e['column_name']} looks like a rename (matched type). Re-point the mapping "
                f"once confirmed â nothing was inferred automatically.")
    if e["event_type"] == "TYPE_CHANGE":
        return ("REVIEW", f"{e['column_name']} changed {e['previous_data_type']} -> {e['current_data_type']}. "
                f"Silver coerces with try_cast; confirm no values were lost.")
    if any(h in col for h in PII_HINTS):
        return ("PII_CANDIDATE", f"{e['column_name']} looks personal. In silver already; classify it and "
                f"keep it out of any metric view until a mask exists.")
    if any(typ.startswith(t) for t in NUMERIC):
        return ("SEMANTIC_CANDIDATE", f"{e['column_name']} is numeric and not in any metric view. If it is a "
                f"business measure it needs a definition and an owner before exposure.")
    if typ.startswith("date") or typ.startswith("timestamp"):
        return ("DIMENSION_CANDIDATE", f"{e['column_name']} is a date. It could become a dimension; that is "
                f"a review, not an automatic change.")
    return ("NO_SEMANTIC_IMPACT", f"{e['column_name']} is carried in silver and is not a semantic concern.")


def evidence_for(e):
    col = (e["column_name"] or "").lower()
    refs = [m[1] for m in measures if col and col in m[2]]
    ent = entities.get((e["target_schema"], e["target_table"])) if e["target_schema"] else None
    where = f"entity {ent[0]} (domain {ent[1]})" if ent else "no semantic entity bound to this object"
    return (f"referenced by measures: {', '.join(refs)}; {where}" if refs
            else f"referenced by 0 of {len(measures)} measures; {where}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### drafting a measure â the one place a model helps

# COMMAND ----------

_product_cache = {}


def product_for(column):
    """Which gold product holds this column? Returns (domain, table) or (None, None).

    The source object points at bronze; the semantic entity points at gold. A measure can only be
    drafted for a column that already lives in a product, so the column name is the join between them.
    """
    col = (column or "").lower()
    if col in _product_cache:
        return _product_cache[col]
    for (schema, table), (entity_id, dom) in entities.items():
        try:
            cols = [c.lower() for c in spark.table(f"{CATALOG}.{schema}.{table}").columns]
        except Exception:
            continue
        if col in cols:
            _product_cache[col] = (dom, f"{CATALOG}.{schema}.{table}")
            return _product_cache[col]
    _product_cache[col] = (None, None)
    return (None, None)


SYSTEM = (
    "You propose a business measure for a Databricks metric view. Reply with JSON only, no prose, no fences.\n"
    "Schema: {\"is_measure\": true|false, \"measure_name\": snake_case, \"business_definition\": one sentence "
    "a finance person would sign, \"sql_expression\": an aggregate over the given column, \"aggregation\": "
    "SUM|AVG|COUNT|MIN|MAX, \"confidence\": 0-1}.\n"
    "Rules: use only the column supplied; never invent columns; the expression must be one of "
    "SUM(col), AVG(col), MIN(col), MAX(col), COUNT(col), COUNT(DISTINCT col). "
    "If the column is an identifier, a flag, or not a meaningful number, return {\"is_measure\": false}."
)

DRAFT_OK = re.compile(r"^(SUM|AVG|MIN|MAX|COUNT)\(\s*(DISTINCT\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*\)$", re.I)


def budget_ok():
    """The cap is a row, not a promise: BLOCKED means no model call this month."""
    try:
        r = spark.sql("""SELECT status FROM insurance.control.ctl_agent_budget
                         WHERE agent_id='AGENT_SCHEMA_DRIFT'
                           AND period=date_format(current_date(),'yyyy-MM')""").collect()
        return (not r) or (r[0]["status"] != "BLOCKED")
    except Exception:
        return True


def draft_measure(ev, table, domain):
    """One model call. Returns a dict or None. Never raises."""
    if not budget_ok():
        return {"skipped": True, "reason": "monthly agent budget exhausted", "tokens": 0, "cost": 0.0}
    try:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.serving import ChatMessage, ChatMessageRole
        w = WorkspaceClient()

        col = ev["column_name"]
        sample = [str(r[0]) for r in spark.sql(
            f"SELECT `{col}` FROM {table} WHERE `{col}` IS NOT NULL LIMIT 5").collect()]
        payload = {
            "column": col, "type": ev["current_data_type"], "table": table,
            "sample_values": sample, "domain": domain,
            "existing_measures": [m[1] for m in measures][:30],
        }
        resp = w.serving_endpoints.query(
            name=MODEL,
            messages=[ChatMessage(role=ChatMessageRole.SYSTEM, content=SYSTEM),
                      ChatMessage(role=ChatMessageRole.USER, content=json.dumps(payload))],
            max_tokens=400, temperature=0.0)
        text = resp.choices[0].message.content.strip()
        text = re.sub(r"^```(json)?|```$", "", text, flags=re.M).strip()
        out = json.loads(text)

        usage = resp.usage
        tokens = (usage.prompt_tokens or 0) + (usage.completion_tokens or 0) if usage else 0
        cost = round(tokens * 0.0000367, 4)

        if not out.get("is_measure"):
            return {"skipped": True, "tokens": tokens, "cost": cost, "name": None}

        name = str(out.get("measure_name", "")).strip().lower()
        expr = str(out.get("sql_expression", "")).strip()
        m = DRAFT_OK.match(expr)
        if not m or m.group(3).lower() != col.lower():
            return {"skipped": True, "reason": f"expression rejected: {expr!r}", "tokens": tokens, "cost": cost}
        if not re.fullmatch(r"[a-z][a-z0-9_]{2,48}", name):
            return {"skipped": True, "reason": f"name rejected: {name!r}", "tokens": tokens, "cost": cost}
        if any(m[1] == name for m in measures):
            return {"skipped": True, "reason": f"name exists: {name}", "tokens": tokens, "cost": cost}

        return {"skipped": False, "name": name, "definition": out.get("business_definition", "").strip(),
                "expression": expr, "aggregation": (out.get("aggregation") or "SUM").upper(),
                "confidence": out.get("confidence"), "tokens": tokens, "cost": cost}
    except Exception as exc:
        return {"skipped": True, "reason": f"{type(exc).__name__}: {str(exc)[:160]}", "tokens": 0, "cost": 0.0}

# COMMAND ----------

obj_map = {r["object_id"]: (r["target_schema"], r["target_table"], r["target_catalog"])
           for r in spark.table(f"{CTL}.ctl_source_object")
                       .select("object_id", "target_schema", "target_table", "target_catalog").collect()}

rows, drafts, calls = [], [], []

for e in pending:
    impact, rec = decide(e)
    tgt = obj_map.get(e["object_id"], (None, None, None))
    ev = e.asDict()
    ev["target_schema"], ev["target_table"] = tgt[0], tgt[1]
    evidence = evidence_for(ev)

    # one model call, only for numeric candidates on an object that is a product
    if impact == "SEMANTIC_CANDIDATE" and USE_LLM and MODEL and MODE == "apply":
        domain, table = product_for(e["column_name"])
        if table and domain:
            d = draft_measure(ev, table, domain)
            calls.append(d)
            if not d["skipped"]:
                drafts.append((e, d, domain))
                rec = (f"{e['column_name']} is numeric and unused. Drafted measure `{d['name']}` "
                       f"({d['expression']}) â awaiting owner approval.")
            elif d.get("reason"):
                rec = f"{rec} Drafting skipped: {d['reason']}."
        else:
            rec = f"{rec} Not in any gold product yet â drafting skipped."

    rows.append((rid("IMP"), e["schema_event_id"], RUN_ID, e["object_id"], e["column_name"],
                 e["event_type"], impact, rec, evidence,
                 "PENDING" if impact != "NO_SEMANTIC_IMPACT" else "AUTO", e["detected_at"]))

# COMMAND ----------

if MODE == "apply" and rows:
    (spark.createDataFrame(rows,
        "impact_id string, schema_event_id string, pipeline_run_id string, object_id string, "
        "column_name string, event_type string, impact_type string, recommendation string, "
        "evidence string, approval_status string, detected_at timestamp")
     .write.mode("append").saveAsTable(f"{CTL}.ctl_semantic_impact"))

# draft measures â always DRAFT, never approved
if MODE == "apply" and drafts:
    mrows = [(f"MEA_{dom}_{d['name'].upper()[:24]}", dom, d["name"],
              d["definition"] or "Drafted by the schema drift agent; needs an owner.",
              d["expression"], d["aggregation"], None, None, None, AGENT, "DRAFT")
             for (_e, d, dom) in drafts]
    (spark.createDataFrame(mrows,
        "measure_id string, domain_id string, measure_name string, business_definition string, "
        "sql_expression string, aggregation_type string, format_string string, unit string, "
        "synonyms array<string>, owner string, approval_status string")
     .write.mode("append").saveAsTable(f"{CATALOG}.semantic.ctl_semantic_measure"))

# the cost ledger â same table the DQ agent uses
if MODE == "apply" and calls:
    total_tokens = sum(c.get("tokens", 0) for c in calls)
    total_cost = round(sum(c.get("cost", 0.0) for c in calls), 4)
    (spark.createDataFrame(
        [(rid("RUN"), AGENT, f"drift review for {OBJECT or 'ALL'} Â· run {RUN_ID}", "COMPLETED",
          json.dumps({"events": len(pending)})[:2000],
          json.dumps({"drafted": len(drafts), "cost_usd": total_cost,
                      "decisions": [{"skipped": c.get("skipped"), "reason": c.get("reason")} for c in calls]})[:4000],
          MODEL, total_tokens, 0, now(), now())],
        "agent_run_id string, agent_id string, business_request string, execution_status string, "
        "input_payload string, output_payload string, model_endpoint string, token_usage long, "
        "execution_duration int, started_at timestamp, completed_at timestamp")
     .write.mode("append").saveAsTable(f"{CTL}.ctl_agent_execution_log"))
    print(f"model calls: {len(calls)} Â· tokens {total_tokens} Â· cost ${total_cost}")

# COMMAND ----------

summary = {}
for r in rows:
    summary[r[6]] = summary.get(r[6], 0) + 1

if MODE == "apply":
    audit_task(RUN_ID, TASK, OBJECT or "ALL", "SUCCESS", started)

display(spark.createDataFrame(
    [(r[3], r[4], r[5], r[6], r[9], r[7]) for r in rows],
    "object string, column string, event string, impact string, status string, recommendation string"))
print(json.dumps({"events": len(rows), "by_impact": summary, "drafted": len(drafts)}))
dbutils.notebook.exit(json.dumps({"events": len(rows), "by_impact": summary, "drafted": len(drafts)}))
