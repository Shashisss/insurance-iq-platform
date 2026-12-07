# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # agent eval â Genie golden set
# MAGIC Asks every active case in `control.ctl_agent_eval_case`, scores the answer, and writes one row to
# MAGIC `control.ctl_agent_eval_result`.
# MAGIC
# MAGIC Three ways a case can fail:
# MAGIC
# MAGIC | check | what it catches |
# MAGIC |---|---|
# MAGIC | `must_sql` | the agent didn't use the semantic layer (`MEASURE(...)`, the right measure name) |
# MAGIC | `must_not_sql` | the agent produced the known-wrong query (`AVG(loss_ratio)`, an unmasked table) |
# MAGIC | `expect_regex` | the number in the answer drifted from the expected one |
# MAGIC
# MAGIC A case passes only when all three hold. Nothing is written to any product table.

# COMMAND ----------

dbutils.widgets.text("space_filter", "")      # empty = all spaces
dbutils.widgets.text("limit", "40")
dbutils.widgets.text("mode", "apply")

SPACE_FILTER = dbutils.widgets.get("space_filter").strip()
LIMIT = int(dbutils.widgets.get("limit").strip() or "40")
MODE = dbutils.widgets.get("mode").strip().lower()

import datetime
import json
import re
import time
import uuid

from pyspark.sql import functions as F

# COMMAND ----------

cases = (spark.table("insurance.control.ctl_agent_eval_case")
              .filter(F.col("active_flag") == True))
if SPACE_FILTER:
    cases = cases.filter(F.col("space_name") == SPACE_FILTER)
cases = cases.orderBy("space_name", "case_id").limit(LIMIT).collect()

print(f"cases: {len(cases)}  Â·  mode {MODE}")

# COMMAND ----------

from databricks.sdk import WorkspaceClient

W = WorkspaceClient()


def ask(space_id, question, timeout_s=120):
    """One Genie question, waited on. Returns (status, sql, answer, conversation_id)."""
    msg = W.genie.start_conversation_and_wait(space_id=space_id, content=question,
                                             timeout=datetime.timedelta(seconds=timeout_s))
    sql, answer = [], []
    for a in (msg.attachments or []):
        if a.query and a.query.query:
            sql.append(a.query.query)
        if a.text and a.text.content:
            answer.append(a.text.content)
    return (str(msg.status), " ".join(sql), " ".join(answer), getattr(msg, "conversation_id", None))


def score(case, sql, answer):
    """(passed, [failed checks])"""
    failed = []
    low_sql = re.sub(r"\s+", " ", (sql or "").lower().replace("`", ""))
    for needle in (case["must_sql"] or []):
        if needle.lower() not in low_sql:
            failed.append(f"sql missing: {needle}")
    for needle in (case["must_not_sql"] or []):
        if needle.lower() in low_sql:
            failed.append(f"sql contains: {needle}")
    rx = case["expect_regex"]
    if rx:
        flat = re.sub(r"[,\s]", "", answer or "")
        if not re.search(rx, flat):
            failed.append(f"answer does not match /{rx}/")
    return (len(failed) == 0, failed)

# COMMAND ----------

EVIDENCE = []

for c in cases:
    started = time.time()
    row = {"case_id": c["case_id"], "space_name": c["space_name"], "space_id": c["space_id"],
           "status": "ERROR", "passed": False, "failed": "", "sql": "", "answer": "",
           "conversation_id": None}
    try:
        status, sql, answer, cid = ask(c["space_id"], c["question"])
        row["conversation_id"] = cid
        passed, failed = score(c, sql, answer)
        row.update(status=status, passed=passed,
                   failed="; ".join(failed)[:500], sql=sql[:3000], answer=answer[:1500])
    except Exception as exc:
        row.update(status="ERROR", failed=f"{type(exc).__name__}: {str(exc)[:200]}")

    row["latency_s"] = round(time.time() - started, 1)
    EVIDENCE.append(row)
    print(f"  {row['case_id']:<22} {'PASS' if row['passed'] else 'FAIL':<5} {row['latency_s']:>5}s  {row['failed'][:90]}")

# COMMAND ----------

if MODE == "apply" and EVIDENCE:
    eval_run = f"EVAL_{uuid.uuid4().hex[:8].upper()}"
    stamp = datetime.datetime.utcnow()
    rows = [(eval_run, r["case_id"], r["space_name"], r["space_id"], r["status"],
             r["passed"], r["failed"], r["sql"], r["answer"], r["latency_s"], r["conversation_id"], stamp)
            for r in EVIDENCE]
    (spark.createDataFrame(rows,
        "eval_run_id string, case_id string, space_name string, space_id string, status string, "
        "passed boolean, failed_checks string, sql_text string, answer_text string, "
        "latency_s double, conversation_id string, evaluated_at timestamp")
     .write.mode("append").saveAsTable("insurance.control.ctl_agent_eval_result"))
    print(f"wrote {len(rows)} rows as {eval_run}")

# COMMAND ----------

total = len(EVIDENCE)
wins = sum(1 for r in EVIDENCE if r["passed"])
by_space = {}
for r in EVIDENCE:
    s = by_space.setdefault(r["space_name"], [0, 0])
    s[0] += 1
    s[1] += 1 if r["passed"] else 0

display(spark.createDataFrame(
    [(k, v[0], v[1], round(100.0 * v[1] / v[0], 1)) for k, v in sorted(by_space.items())],
    "space string, cases int, passed int, pct double"))
print(f"score: {wins}/{total} = {round(100.0 * wins / total, 1)}%")
dbutils.notebook.exit(json.dumps({"cases": total, "passed": wins,
                                  "pct": round(100.0 * wins / total, 1)}))