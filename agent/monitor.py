# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Agent ÃÂ· Monitor
# MAGIC One screen over the agent lifecycle: **run Ã¢ÂÂ propose Ã¢ÂÂ approve Ã¢ÂÂ enforce**.
# MAGIC Read-only. Nothing here writes.

# COMMAND ----------

CTL = "insurance.control"
AUD = "insurance.audit"

# last pipeline run, for the enforcement panel
last_run = spark.sql(f"SELECT MAX(pipeline_run_id) AS r FROM {AUD}.audit_task_execution").collect()[0]["r"]
print(f"agent monitor ÃÂ· latest pipeline run: {last_run}")

# COMMAND ----------

# MAGIC %md ### 1 ÃÂ· Agent runs and spend

# COMMAND ----------

spend = spark.sql(f"""
    SELECT agent_id, model_endpoint, COUNT(*) AS runs,
           SUM(token_usage) AS tokens,
           ROUND(SUM(CAST(get_json_object(output_payload, '$.cost_usd') AS DOUBLE)), 4) AS cost_usd,
           MAX(started_at) AS last_run
    FROM {CTL}.ctl_agent_execution_log
    GROUP BY agent_id, model_endpoint
""")
display(spend)
total = spark.sql(f"""
    SELECT ROUND(COALESCE(SUM(CAST(get_json_object(output_payload, '$.cost_usd') AS DOUBLE)), 0), 4) AS c
    FROM {CTL}.ctl_agent_execution_log""").collect()[0]["c"]
print(f"total spend: ${total}")

# COMMAND ----------

# MAGIC %md ### 2 ÃÂ· Proposals and their state

# COMMAND ----------

display(spark.sql(f"""
    SELECT dq_rule_id, column_name, rule_type, rule_expression, severity, reject_action,
           approval_status, active_flag
    FROM {CTL}.ctl_dq_rule_master
    WHERE dq_rule_id LIKE 'AGT_%'
    ORDER BY dq_rule_id
"""))

# COMMAND ----------

# MAGIC %md ### 3 ÃÂ· Approval trail

# COMMAND ----------

display(spark.sql(f"""
    SELECT approval_id, proposed_configuration AS rule_id, approval_status,
           reviewed_by, reviewed_at, comments
    FROM {CTL}.ctl_agent_approval
    ORDER BY reviewed_at DESC NULLS LAST
"""))

# COMMAND ----------

# MAGIC %md ### 4 ÃÂ· Enforcement on the latest run

# COMMAND ----------

display(spark.sql(f"""
    SELECT e.dq_rule_id, m.severity, e.total_records, e.failed_records,
           e.failure_percentage, e.execution_status
    FROM {CTL}.ctl_dq_rule_execution e
    JOIN {CTL}.ctl_dq_rule_master  m USING (dq_rule_id)
    WHERE e.pipeline_run_id = '{last_run}' AND e.dq_rule_id LIKE 'AGT_%'
    ORDER BY e.dq_rule_id
"""))

# COMMAND ----------

# MAGIC %md ### 5 ÃÂ· Is the loop healthy?

# COMMAND ----------

summary = spark.sql(f"""
    SELECT
      (SELECT COUNT(*) FROM {CTL}.ctl_agent_registry WHERE active_flag) AS agents_active,
      (SELECT COUNT(*) FROM {CTL}.ctl_dq_rule_master WHERE dq_rule_id LIKE 'AGT_%')                        AS proposed,
      (SELECT COUNT(*) FROM {CTL}.ctl_dq_rule_master WHERE dq_rule_id LIKE 'AGT_%' AND approval_status='APPROVED') AS approved,
      (SELECT COUNT(*) FROM {CTL}.ctl_dq_rule_master WHERE dq_rule_id LIKE 'AGT_%' AND approval_status='DRAFT')    AS awaiting,
      (SELECT COUNT(*) FROM {CTL}.ctl_dq_rule_execution WHERE pipeline_run_id='{last_run}' AND dq_rule_id LIKE 'AGT_%') AS enforced_last_run
""")
display(summary)

# COMMAND ----------

