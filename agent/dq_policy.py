# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Agent Â· DQ Rule Proposer (Policy)
# MAGIC Profiles `gold.policy_360`, asks the Opus endpoint for candidate data-quality rules,
# MAGIC **validates every proposal against real rows**, and writes them as `DRAFT`.
# MAGIC
# MAGIC It cannot activate a rule. A human approves; the existing gate enforces.
# MAGIC
# MAGIC **Budget:** hard stop at $5.00 cumulative. Every call is logged to
# MAGIC `control.ctl_agent_execution_log` with tokens and cost.

# COMMAND ----------

import json, time, re
from datetime import datetime, timezone

from pyspark.sql import functions as F
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole

AGENT_ID = "AGENT_DQ_POLICY"
MODEL = "databricks-claude-opus-4-5"

# rate card, USD per token (assumption - recompute from the console after the first call)
RATE_IN = 15.0 / 1_000_000
RATE_OUT = 75.0 / 1_000_000
BUDGET_USD = 5.0
MAX_TOKENS = 1200

CTL, GLD = "insurance.control", "insurance.gold"
TARGET = f"{GLD}.policy_360"

# COMMAND ----------

for _n, _d in (("mode", "apply"), ("max_calls", "2")):
    dbutils.widgets.text(_n, _d)
MODE = dbutils.widgets.get("mode").strip().lower()
MAX_CALLS = int(dbutils.widgets.get("max_calls"))

# cumulative spend so far, parsed from the execution log
spent = spark.sql(f"""
    SELECT COALESCE(SUM(CAST(get_json_object(output_payload, '$.cost_usd') AS DOUBLE)), 0) AS usd
    FROM {CTL}.ctl_agent_execution_log WHERE agent_id = '{AGENT_ID}'
""").collect()[0]["usd"]

print(f"agent {AGENT_ID} Â· model {MODEL}")
print(f"spent so far   : ${spent:.4f}")
print(f"budget         : ${BUDGET_USD:.2f}  (headroom ${BUDGET_USD - spent:.4f})")
if spent >= BUDGET_USD:
    raise RuntimeError(f"budget exhausted: ${spent:.4f} of ${BUDGET_USD:.2f}")

# COMMAND ----------

# MAGIC %md ### 1 Â· Profile the product (no row data leaves the warehouse)

# COMMAND ----------

PROFILE_COLS = ["premium_amount", "total_coverage_limit", "claims_count", "claims_approved_amount",
                "days_to_expiry", "policy_status", "line_of_business", "state",
                "underwriting_tier", "is_active", "effective_date", "expiration_date"]

parts = ["COUNT(*) AS n_rows"]
for c in PROFILE_COLS:
    parts += [f"COUNT(*) - COUNT(`{c}`) AS `{c}__nulls`",
              f"COUNT(DISTINCT `{c}`) AS `{c}__distinct`",
              f"CAST(MIN(`{c}`) AS STRING) AS `{c}__min`",
              f"CAST(MAX(`{c}`) AS STRING) AS `{c}__max`"]

prof_row = spark.sql("SELECT " + ", ".join(parts) + f" FROM {TARGET}").collect()[0].asDict()

profile = {"table": TARGET, "rows": prof_row["n_rows"], "columns": {}}
for c in PROFILE_COLS:
    profile["columns"][c] = {
        "nulls": prof_row[f"{c}__nulls"],
        "distinct": prof_row[f"{c}__distinct"],
        "min": prof_row[f"{c}__min"],
        "max": prof_row[f"{c}__max"],
    }

print(f"profiled {len(PROFILE_COLS)} columns over {profile['rows']:,} rows")

# COMMAND ----------

# MAGIC %md ### 2 Â· Ask the model

# COMMAND ----------

SYSTEM = """You are a data quality analyst for an insurance policy book.
You receive a column profile (no row data). Propose at most 5 data quality rules that the evidence supports.

Return ONLY a JSON array. Each element:
{"rule_type": one of NOT_NULL|UNIQUE|IN_RANGE|REGEX|IN_LIST|EXPRESSION,
 "column_name": "<column>",
 "expression": "<for IN_RANGE 'min,max'; for REGEX the pattern; for IN_LIST comma values; for EXPRESSION a SQL predicate; null otherwise>",
 "severity": "CRITICAL"|"HIGH"|"MEDIUM"|"LOW",
 "reject_action": "QUARANTINE"|"WARN",
 "reason": "<one sentence citing the profile evidence>"}

Rules: only propose where the profile shows a real problem or a clear business constraint.
Prefer CRITICAL for keys and grain, HIGH for money, MEDIUM for domains, LOW for style.
Do not propose a rule that the profile shows would reject more than 1% of rows."""

user_msg = "Column profile:\n" + json.dumps(profile, indent=1, default=str)
est_in = int(len(SYSTEM + user_msg) / 3.5)

est_cost = est_in * RATE_IN + MAX_TOKENS * RATE_OUT
if spent + est_cost > BUDGET_USD:
    raise RuntimeError(f"budget stop: spent ${spent:.4f}, this call could cost up to ${est_cost:.4f}, "
                       f"budget ${BUDGET_USD:.2f}")

print(f"estimated worst-case cost of this call: ${est_cost:.4f}")

w = WorkspaceClient()
t0 = time.time()
resp = w.serving_endpoints.query(
    name=MODEL,
    messages=[ChatMessage(role=ChatMessageRole.SYSTEM, content=SYSTEM),
              ChatMessage(role=ChatMessageRole.USER, content=user_msg)],
    max_tokens=MAX_TOKENS, temperature=0)
dur_ms = int((time.time() - t0) * 1000)

u = getattr(resp, "usage", None)
t_in = getattr(u, "prompt_tokens", est_in) or est_in
t_out = getattr(u, "completion_tokens", 0) or 0
cost = t_in * RATE_IN + t_out * RATE_OUT
spent += cost

raw = (resp.choices[0].message.content or "") if resp.choices else ""
print(f"call: {dur_ms} ms Â· in {t_in} / out {t_out} tokens Â· ${cost:.5f} Â· running ${spent:.4f}")

# COMMAND ----------

# MAGIC %md ### 3 Â· Parse and validate every proposal against real rows

# COMMAND ----------

def parse_rules(text):
    m = re.search(r"\[.*\]", text, re.S)
    if not m:
        return []
    try:
        return json.loads(m.group(0))
    except Exception:
        return []

def failing_rows(rule):
    rt = (rule.get("rule_type") or "").upper()
    col = rule.get("column_name")
    ex = (rule.get("expression") or "").strip()
    if rt == "NOT_NULL":
        pred = f"`{col}` IS NULL"
    elif rt == "UNIQUE":
        pred = f"`{col}` IS NULL"
    elif rt == "IN_RANGE":
        lo, hi = [x.strip() for x in ex.split(",")][:2]
        pred = f"`{col}` < {lo} OR `{col}` > {hi}"
    elif rt == "REGEX":
        pred = f"NOT (`{col}` RLIKE '{ex}')"
    elif rt == "IN_LIST":
        vals = ", ".join("'%s'" % v.strip() for v in ex.split(",") if v.strip())
        pred = f"`{col}` NOT IN ({vals})"
    elif rt == "EXPRESSION":
        pred = f"NOT ({ex})"
    else:
        return None
    if any(t in pred.lower() for t in (";", "drop ", "delete ", "update ", "insert ")):
        return None
    return spark.sql(f"SELECT COUNT(*) AS n FROM {TARGET} WHERE {pred}").collect()[0]["n"]

rules = parse_rules(raw)
print(f"model returned {len(rules)} proposals")
# print(rules)

validated = []
for i, r in enumerate(rules[:5], 1):
    n = failing_rows(r)
    if n is None:
        print(f"  skipped {r.get('rule_type')} â not executable")
        continue
    pct = (n / profile["rows"] * 100) if profile["rows"] else 0
    verdict = "propose" if pct <= 1.0 else "REJECT (>1% of rows)"
    validated.append({**r, "failed_rows": n, "pct": round(pct, 3), "verdict": verdict})
    print(f"  {r.get('rule_type'):<11} {str(r.get('column_name')):<22} {n:>5} rows ({pct:5.2f}%) -> {verdict}")

# COMMAND ----------

# MAGIC %md ### 4 Â· Write as DRAFT â nothing activates itself

# COMMAND ----------

now = datetime.now(timezone.utc)
kept = [v for v in validated if v["verdict"] == "propose"]

if MODE == "apply" and kept:
    # proposals are append-only: each run gets its own id prefix, so approving one run
    # never gets overwritten by the next. Nothing is deleted.
    RUN_TAG = now.strftime("%m%d%H%M")
    rows = []
    for i, v in enumerate(kept, 1):
        rows.append((
            f"AGT_POL_{RUN_TAG}_{i:02d}",
            f"policy_360 {v.get('rule_type')} {v.get('column_name')} (agent-proposed)",
            "POLICY_360",
            v.get("column_name"),
            (v.get("rule_type") or "").upper(),
            v.get("expression"),
            (v.get("severity") or "MEDIUM").upper(),
            "PERCENTAGE",
            0.0,
            (v.get("reject_action") or "WARN").upper(),
            False,          # active_flag = false
            "DRAFT",        # approval_status
            "GOLD",
        ))
    (spark.createDataFrame(rows,
        "dq_rule_id string, rule_name string, object_id string, column_name string, rule_type string, "
        "rule_expression string, severity string, threshold_type string, threshold_value double, "
        "reject_action string, active_flag boolean, approval_status string, dq_layer string")
     .withColumn("threshold_value", F.col("threshold_value").cast("decimal(10,4)"))
     .write.mode("append").saveAsTable(f"{CTL}.ctl_dq_rule_master"))
    print(f"wrote {len(kept)} DRAFT rules to ctl_dq_rule_master")

if MODE == "apply":
    payload = json.dumps({"proposals": validated, "cost_usd": round(cost, 6),
                          "prompt_tokens": t_in, "completion_tokens": t_out}, default=str)[:30000]
    log = [(f"RUN_{int(now.timestamp())}", AGENT_ID,
            "propose DQ rules for policy_360", "SUCCESS",
            json.dumps(profile, default=str)[:30000], payload, MODEL,
            int(t_in + t_out), dur_ms, now, now)]
    spark.createDataFrame(log,
        "agent_run_id string, agent_id string, business_request string, execution_status string, "
        "input_payload string, output_payload string, model_endpoint string, token_usage long, "
        "execution_duration long, started_at timestamp, completed_at timestamp") \
        .write.mode("append").saveAsTable(f"{CTL}.ctl_agent_execution_log")
    print(f"logged agent run Â· total spend now ${spent:.4f} of ${BUDGET_USD:.2f}")

# COMMAND ----------

print(f"remaining budget: ${BUDGET_USD - spent:.4f}")
display(spark.createDataFrame([(v["rule_type"], str(v["column_name"]), v["severity"],
                                 v["failed_rows"], v["pct"], v["verdict"], v.get("reason","")[:80])
                                for v in validated],
    "rule_type string, column string, severity string, failed_rows long, pct double, verdict string, reason string"))