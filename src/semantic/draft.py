"""Measure drafting â one model call, one DRAFT row, never an approval.

Shared by the drift agent and the post-gold drafter so there is a single implementation of the
prompt, the validation and the cost accounting.
"""
import json
import re

MODEL_FALLBACK = "databricks-claude-opus-4-5"
BUDGET_AGENT = "AGENT_SCHEMA_DRIFT"      # the same monthly cap pays for both drafters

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
NAME_OK = re.compile(r"^[a-z][a-z0-9_]{2,48}$")


def model_for(spark):
    try:
        r = spark.sql("""SELECT model_endpoint FROM insurance.control.ctl_agent_registry
                         WHERE agent_id='AGENT_SCHEMA_DRIFT' AND active_flag""").collect()
        return r[0][0] if r else MODEL_FALLBACK
    except Exception:
        return MODEL_FALLBACK


def budget_ok(spark):
    """The cap is a row, not a promise: BLOCKED means no model call this month."""
    try:
        r = spark.sql(f"""SELECT status FROM insurance.control.ctl_agent_budget
                          WHERE agent_id='{BUDGET_AGENT}'
                            AND period=date_format(current_date(),'yyyy-MM')""").collect()
        return (not r) or (r[0]["status"] != "BLOCKED")
    except Exception:
        return True


def draft_for(spark, column, table, domain, existing_names, existing_exprs, sample_limit=5):
    """One model call for one column. Returns a dict; never raises."""
    if not budget_ok(spark):
        return {"skipped": True, "reason": "monthly agent budget exhausted", "tokens": 0, "cost": 0.0}

    model = model_for(spark)
    try:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.serving import ChatMessage, ChatMessageRole

        sample = [str(r[0]) for r in spark.sql(
            f"SELECT `{column}` FROM {table} WHERE `{column}` IS NOT NULL LIMIT {sample_limit}").collect()]
        payload = {
            "column": column, "table": table, "domain": domain,
            "sample_values": sample, "existing_measures": existing_names[:30],
        }
        resp = WorkspaceClient().serving_endpoints.query(
            name=model,
            messages=[ChatMessage(role=ChatMessageRole.SYSTEM, content=SYSTEM),
                      ChatMessage(role=ChatMessageRole.USER, content=json.dumps(payload))],
            max_tokens=400, temperature=0.0)

        text = re.sub(r"^```(json)?|```$", "", resp.choices[0].message.content.strip(), flags=re.M).strip()
        out = json.loads(text)

        usage = resp.usage
        tokens = (usage.prompt_tokens or 0) + (usage.completion_tokens or 0) if usage else 0
        cost = round(tokens * 0.0000367, 4)

        if not out.get("is_measure"):
            return {"skipped": True, "reason": "model says not a measure", "tokens": tokens, "cost": cost}

        name = str(out.get("measure_name", "")).strip().lower()
        expr = str(out.get("sql_expression", "")).strip()
        m = DRAFT_OK.match(expr)
        if not m or m.group(3).lower() != column.lower():
            return {"skipped": True, "reason": f"expression rejected: {expr!r}", "tokens": tokens, "cost": cost}
        if not NAME_OK.match(name):
            return {"skipped": True, "reason": f"name rejected: {name!r}", "tokens": tokens, "cost": cost}
        if name in existing_names or any(column.lower() in e for e in existing_exprs):
            return {"skipped": True, "reason": f"already covered: {name}", "tokens": tokens, "cost": cost}

        return {"skipped": False, "name": name, "definition": out.get("business_definition", "").strip(),
                "expression": expr, "aggregation": (out.get("aggregation") or "SUM").upper(),
                "confidence": out.get("confidence"), "tokens": tokens, "cost": cost, "model": model}
    except Exception as exc:
        return {"skipped": True, "reason": f"{type(exc).__name__}: {str(exc)[:160]}", "tokens": 0, "cost": 0.0}
