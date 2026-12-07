# Databricks notebook source
# MAGIC %md
# MAGIC # incident memory
# MAGIC Reads every failure in `audit_pipeline_error`, reduces it to a **fingerprint**, and keeps a
# MAGIC running record per fingerprint: how often, first seen, last seen, which run.
# MAGIC
# MAGIC Then it proposes a **recovery action** for each fingerprint, using a rule map. Anything the map
# MAGIC doesn't know is classified by one model call â because a novel error is exactly where a model
# MAGIC earns its keep, and there are only a handful of them.
# MAGIC
# MAGIC Nothing here acts. Actions land as `PENDING`; a person or the recovery task (phase 2) activates them.

# COMMAND ----------

dbutils.widgets.text("use_llm", "true")
dbutils.widgets.text("mode", "apply")
USE_LLM = dbutils.widgets.get("use_llm").strip().lower() in ("true", "1", "yes")
MODE = dbutils.widgets.get("mode").strip().lower()

import hashlib
import json
import re
import uuid

from pyspark.sql import functions as F

MODEL = None
reg = spark.table("insurance.control.ctl_agent_registry").filter(F.col("agent_id") == "AGENT_SCHEMA_DRIFT").collect()
if reg:
    MODEL = reg[0]["model_endpoint"]

# COMMAND ----------

def normalise(msg):
    """Strip the volatile parts so the same failure always hashes the same."""
    m = (msg or "").lower()
    m = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", m)
    m = re.sub(r"\b\d{3,}\b", "<n>", m)
    m = re.sub(r"[`'\"][^`'\"]{1,80}[`'\"]", "<id>", m)
    m = re.sub(r"\s+", " ", m).strip()
    return m[:160]


def fingerprint(error_class, object_id, msg):
    raw = f"{error_class or 'Unknown'}|{object_id or '-'}|{normalise(msg)}"
    return hashlib.sha1(raw.encode()).hexdigest()[:16], raw


# rule map: the three recoverable families, and the ones that must never be retried
def rule_action(error_class, msg):
    m = (msg or "").lower()
    if error_class == "SchemaMismatch":
        return ("deactivate_orphan_mapping",
                "A mapped column disappeared. If nothing downstream uses it, deactivating the mapping is "
                "reversible and unblocks the run; otherwise a person restores the column.", 0.9)
    if "cloudaccessdenied" in m or "storage" in m and "authentic" in m:
        return ("retry", "Transient storage authentication on serverless; a retry with backoff normally clears it.", 0.95)
    if error_class == "Py4JJavaError":
        return ("rerun_stage", "Child notebook failed inside the run; one re-run distinguishes a transient from a real fault.", 0.6)
    if error_class in ("NameError", "TypeError", "AnalysisException", "InvalidCheckError"):
        return ("prevent_test", "A code defect. Retrying cannot help â it needs a test that reproduces it.", 0.95)
    return (None, None, 0.0)


SYSTEM = ("You classify a data-pipeline failure into exactly one recovery action. Reply JSON only: "
          '{"action":"retry|rerun_stage|deactivate_orphan_mapping|escalate|prevent_test",'
          '"confidence":0-1,"reason":"one sentence"}.\n'
          "retry = transient infrastructure. rerun_stage = flaky child job. "
          "deactivate_orphan_mapping = a mapped column disappeared and nothing downstream needs it. "
          "escalate = needs a human decision. prevent_test = a code defect that must never retry.")


def llm_action(error_class, msg):
    if not (USE_LLM and MODEL):
        return ("escalate", "No rule matched; classify by hand.", 0.0)
    try:
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.serving import ChatMessage, ChatMessageRole
        w = WorkspaceClient()
        resp = w.serving_endpoints.query(
            name=MODEL,
            messages=[ChatMessage(role=ChatMessageRole.SYSTEM, content=SYSTEM),
                      ChatMessage(role=ChatMessageRole.USER,
                                  content=json.dumps({"error_class": error_class, "message": normalise(msg)}))],
            max_tokens=200, temperature=0.0)
        txt = re.sub(r"^```(json)?|```$", "", resp.choices[0].message.content.strip(), flags=re.M).strip()
        out = json.loads(txt)
        return (out.get("action", "escalate"), out.get("reason", "")[:300], float(out.get("confidence", 0.5)))
    except Exception as exc:
        return ("escalate", f"model unavailable: {type(exc).__name__}", 0.0)

# COMMAND ----------

errors = spark.table("insurance.audit.audit_pipeline_error").select(
    "error_class", "object_id", "error_message", "created_at", "pipeline_run_id").collect()
print(f"errors in the log: {len(errors)}")

agg = {}
for e in errors:
    fp, raw = fingerprint(e["error_class"], e["object_id"], e["error_message"])
    a = agg.setdefault(fp, {"fp": fp, "raw": raw, "class": e["error_class"], "object": e["object_id"],
                            "msg": e["error_message"], "n": 0, "first": e["created_at"],
                            "last": e["created_at"], "run": e["pipeline_run_id"]})
    a["n"] += 1
    if e["created_at"] and (a["first"] is None or e["created_at"] < a["first"]):
        a["first"] = e["created_at"]
    if e["created_at"] and (a["last"] is None or e["created_at"] > a["last"]):
        a["last"] = e["created_at"]

print(f"distinct fingerprints: {len(agg)}")
for a in sorted(agg.values(), key=lambda x: -x["n"])[:8]:
    print(f"  {a['n']:>2}Ã  {a['fp']}  {a['class']:<18} {normalise(a['msg'])[:70]}")

# COMMAND ----------

known = {}
if MODE == "apply":
    known = {r["fingerprint"]: r["action_proposed"] for r in
             spark.table("insurance.control.ctl_incident").select("fingerprint", "action_proposed").collect()}

proposals, incidents = [], []
for a in agg.values():
    action, reason, conf = rule_action(a["class"], a["msg"])
    if action is None:
        action, reason, conf = llm_action(a["class"], a["msg"])
    a.update(action=action, reason=reason, conf=conf)
    incidents.append((a["fp"], a["raw"][:400], a["class"], a["object"], normalise(a["msg"])[:400],
                      a["n"], a["first"], a["last"], a["run"], action))
    if known.get(a["fp"]) != action:
        proposals.append((a["fp"], action, reason, conf, "rule" if rule_action(a["class"], a["msg"])[0] else "model"))

print(f"actions proposed: {len(proposals)} (new or changed)")

# COMMAND ----------

if MODE == "apply" and incidents:
    (spark.createDataFrame(incidents,
        "fingerprint string, signature string, error_class string, object_id string, message string, "
        "occurrences long, first_seen timestamp, last_seen timestamp, last_run_id string, action_proposed string")
     .write.mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable("insurance.control.ctl_incident_stage"))

    spark.sql("""
        MERGE INTO insurance.control.ctl_incident AS t
        USING insurance.control.ctl_incident_stage AS s
        ON t.fingerprint = s.fingerprint
        WHEN MATCHED THEN UPDATE SET
            t.occurrences = s.occurrences, t.last_seen = s.last_seen, t.last_run_id = s.last_run_id,
            t.action_proposed = s.action_proposed,
            t.status = CASE WHEN t.status = 'RESOLVED' THEN 'REOPENED' ELSE t.status END
        WHEN NOT MATCHED THEN INSERT
            (fingerprint, signature, error_class, object_id, message, occurrences,
             first_seen, last_seen, last_run_id, action_proposed, status)
            VALUES (s.fingerprint, s.signature, s.error_class, s.object_id, s.message, s.occurrences,
                    s.first_seen, s.last_seen, s.last_run_id, s.action_proposed, 'OPEN')
    """)
    spark.sql("DROP TABLE IF EXISTS insurance.control.ctl_incident_stage")

if MODE == "apply" and proposals:
    rows = [(f"ACT_{uuid.uuid4().hex[:8].upper()}", fp, action, reason, conf, src, "PENDING")
            for fp, action, reason, conf, src in proposals]
    (spark.createDataFrame(rows,
        "action_id string, fingerprint string, action_proposed string, rationale string, confidence double, "
        "proposed_by string, approval_status string")
     .write.mode("append").saveAsTable("insurance.control.ctl_incident_action"))

# COMMAND ----------

summary = spark.sql("""
    SELECT action_proposed, COUNT(*) incidents, SUM(occurrences) errors
    FROM insurance.control.ctl_incident GROUP BY 1 ORDER BY 3 DESC
""")
display(summary)
dbutils.notebook.exit(json.dumps({
    "errors": len(errors), "fingerprints": len(agg), "proposed": len(proposals)}))
