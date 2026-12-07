# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Agent Â· Approval step
# MAGIC Lists agent-proposed DQ rules and lets a human approve or reject them.
# MAGIC Approval is what makes a rule live: `approval_status = APPROVED` **and** `active_flag = true`.
# MAGIC The DQ gate reads exactly those two conditions.
# MAGIC
# MAGIC Every decision is written to `control.ctl_agent_approval` with reviewer and comment.

# COMMAND ----------

from pyspark.sql import functions as F

for _n, _d in (("action", "list"), ("rule_ids", ""), ("reviewer", ""), ("comment", "")):
    dbutils.widgets.text(_n, _d)

ACTION = dbutils.widgets.get("action").strip().lower()
IDS = [x.strip() for x in dbutils.widgets.get("rule_ids").split(",") if x.strip()]
REVIEWER = dbutils.widgets.get("reviewer").strip()
COMMENT = dbutils.widgets.get("comment").strip()

CTL = "insurance.control"
assert ACTION in ("list", "approve", "reject"), f"action must be list/approve/reject, got {ACTION!r}"

# COMMAND ----------

pending = spark.sql(f"""
    SELECT dq_rule_id, column_name, rule_type, rule_expression, severity, reject_action, approval_status
    FROM {CTL}.ctl_dq_rule_master
    WHERE dq_rule_id LIKE 'AGT_%' AND approval_status <> 'APPROVED'
    ORDER BY dq_rule_id
""")
print("awaiting decision:")
display(pending)

# COMMAND ----------

if ACTION in ("approve", "reject"):
    if not IDS:
        raise ValueError("rule_ids is required for approve/reject")
    if not REVIEWER:
        raise ValueError("reviewer is required - approvals must be attributable")

    new_status = "APPROVED" if ACTION == "approve" else "REJECTED"
    active = "true" if ACTION == "approve" else "false"
    id_list = ",".join(f"'{i}'" for i in IDS)

    spark.sql(f"""
        UPDATE {CTL}.ctl_dq_rule_master
        SET approval_status = '{new_status}', active_flag = {active}
        WHERE dq_rule_id IN ({id_list})
    """)

    rows = [(f"APR_{i}", None, f"{ACTION} {i}", i, new_status, REVIEWER, None, COMMENT) for i in IDS]
    (spark.createDataFrame(rows,
        "approval_id string, agent_run_id string, proposed_action string, proposed_configuration string, "
        "approval_status string, reviewed_by string, reviewed_at timestamp, comments string")
     .withColumn("reviewed_at", F.current_timestamp())
     .write.mode("append").saveAsTable(f"{CTL}.ctl_agent_approval"))

    print(f"{len(IDS)} rule(s) {new_status} by {REVIEWER}")
    display(spark.sql(f"SELECT dq_rule_id, approval_status, active_flag FROM {CTL}.ctl_dq_rule_master WHERE dq_rule_id IN ({id_list})"))

# COMMAND ----------

print("live agent rules (what the next pipeline run will enforce):")
display(spark.sql(f"""
    SELECT dq_rule_id, column_name, rule_type, severity, reject_action
    FROM {CTL}.ctl_dq_rule_master
    WHERE dq_rule_id LIKE 'AGT_%' AND approval_status = 'APPROVED' AND active_flag = true
    ORDER BY dq_rule_id
"""))

# COMMAND ----------

