-- Databricks notebook source
-- 1. 800 policies, 500 customers
SELECT (SELECT COUNT(*) FROM insurance.gold.policy_360)   AS policies,
       (SELECT COUNT(*) FROM insurance.gold.customer_360) AS customers;
-- 800 | 500

SELECT (SELECT COUNT(*) FROM insurance.gold.policy_360)   AS policies,
       (SELECT COUNT(*) FROM insurance.gold.customer_360) AS customers,
       (SELECT COUNT(*) FROM insurance.bronze.customers)  AS source_customer_rows,
       (SELECT COUNT(DISTINCT customer_id) FROM insurance.bronze.customers) AS source_customers;
-- 800 | 500 | 501 | 500

SELECT customer_id, COUNT(*) c FROM insurance.bronze.customers GROUP BY customer_id HAVING c > 1;


-- COMMAND ----------

-- 2. 7.28M on both sides â the reconciliation
SELECT (SELECT ROUND(SUM(premium_amount),0) FROM insurance.gold.policy_360)   AS from_policy_360,
       (SELECT ROUND(SUM(premium_total),0)  FROM insurance.gold.customer_360) AS from_customer_360;
-- 7280562 | 7280562


-- COMMAND ----------

-- top customers by value
SELECT customer_name, customer_type, policies_total, premium_total, claims_total
FROM insurance.gold.customer_360
ORDER BY premium_total DESC LIMIT 10;

-- cross-sell opportunity: one policy only, high premium
SELECT customer_name, policies_total, premium_total, claims_total
FROM insurance.gold.customer_360
WHERE policies_total = 1 AND premium_total > 15000
ORDER BY premium_total DESC LIMIT 10;

-- the reconciliation, side by side
SELECT (SELECT ROUND(SUM(premium_total),0) FROM insurance.gold.customer_360) AS from_customer_360,
       (SELECT ROUND(SUM(premium_amount),0) FROM insurance.gold.policy_360) AS from_policy_360;


-- COMMAND ----------

SELECT o.object_id,
       s.storage_account,
       s.container_name,
       o.source_object,
       concat('/Volumes/', s.storage_account, '/', s.container_name, '/', o.source_object) AS full_path,
       o.file_format,
       o.ingestion_type,
       o.target_catalog || '.' || o.target_schema || '.' || o.target_table AS lands_in
FROM insurance.control.ctl_source_object o
JOIN insurance.control.ctl_source_system s ON o.source_id = s.source_id
WHERE o.object_id = 'CLAIMS';


-- COMMAND ----------

-- 5. the bronze-side reject, for comparison
SELECT claim_id, policy_id, customer_id, loss_date, _dq_status, _pipeline_run_id
FROM insurance.bronze.claim
WHERE _dq_status = 'REJECTED';

select * from insurance.control.ctl_pipeline_master


-- COMMAND ----------

-- 1. every silver rule for the latest run â which one caught rows
SELECT e.dq_rule_id,
       m.rule_name,
       m.rule_type,
       m.column_name,
       e.total_records,
       e.failed_records,
       e.failure_percentage,
       m.threshold_value,
       e.execution_status
FROM insurance.control.ctl_dq_rule_execution e
JOIN insurance.control.ctl_dq_rule_master  m USING (dq_rule_id)
WHERE m.dq_layer = 'SILVER'
  AND e.pipeline_run_id = (
        SELECT pipeline_run_id FROM insurance.audit.audit_task_execution
        GROUP BY pipeline_run_id ORDER BY MAX(start_ts) DESC LIMIT 1)
ORDER BY e.failed_records DESC, e.dq_rule_id;


-- COMMAND ----------

SELECT claim_id, reported_amount, _dq_status, _pipeline_run_id
FROM insurance.silver.claim
WHERE _dq_status = 'REJECTED'

-- COMMAND ----------

select * from insurance.gold.fact_claim;
select * from insurance.audit. audit_pipeline_run;
select * from insurance.control.ctl_source_object; 
select * from insurance.control.ctl_source_system;
select * from insurancepoc.control.ctl_source_system limit 1;
select * from insurance.control.ctl_dq_rule_master;
select * from insurance.bronze.claim where reported_amount <1 //-500
//SRC_INSURANCE_POC	Insurance	FILE_BASED	INSURANCE	Synthetic operational insurance source datasets	true	//2026-11-24T18:05:27.367+00:00	2026-11-24T18:05:27.367+00:00#

-- COMMAND ----------

-- ============================================================================
--  insurance claims pipeline â read-only query pack
--  catalog: insurance   (control / audit / bronze / silver / gold / quarantine)
--
--  Every statement is a SELECT. Nothing here writes, creates or modifies.
--  Queries that say "latest run" resolve the run id themselves, so they run
--  as-is; swap in a literal where a specific run is wanted.
--
--  Run ids: interactive runs are PIPERUN_<timestamp>_<suffix>, job runs are
--  PIPERUN_<job_run_id>. They are NOT in lexicographic order, so every query
--  resolves 'latest' by start_ts rather than by MAX(pipeline_run_id).
--
--  Job runs write audit_pipeline_run through the 00_open_run / 99_close_run tasks,
--  so section 1 works for both job and notebook-orchestrated runs.
-- ============================================================================

-- COMMAND ----------

select * from insurance.audit.audit_pipeline_run

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 1. Latest run â status and counts
--    Written by 00_open_run at start and 99_close_run at the end (run_if ALL_DONE),
--    so a failed run is still closed out with status FAILED and its counts.

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    pipeline_run_id,
    pipeline_id,
    environment,
    status,
    started_at,
    completed_at,
    ROUND(TIMESTAMPDIFF(SECOND, started_at, completed_at) / 60.0, 1) AS minutes,
    triggered_by,
    source_count,
    target_count
FROM insurance.audit.audit_pipeline_run
WHERE pipeline_run_id = (
    SELECT pipeline_run_id FROM insurance.audit.audit_task_execution
    GROUP BY pipeline_run_id ORDER BY MAX(start_ts) DESC LIMIT 1
);

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 2. Latest run â task roll-up (task-level detail behind section 1)

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    pipeline_run_id,
    COUNT(*)                                        AS tasks,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS succeeded,
    SUM(CASE WHEN status = 'FAILED'  THEN 1 ELSE 0 END) AS failed,
    MIN(start_ts)                                   AS run_start,
    MAX(end_ts)                                     AS run_end,
    ROUND(TIMESTAMPDIFF(SECOND, MIN(start_ts), MAX(end_ts)), 1) AS seconds
FROM insurance.audit.audit_task_execution
WHERE pipeline_run_id = (
    SELECT pipeline_run_id FROM insurance.audit.audit_task_execution
    GROUP BY pipeline_run_id ORDER BY MAX(start_ts) DESC LIMIT 1
)
GROUP BY pipeline_run_id;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 3. Task timeline for the latest run

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    task_name,
    object_id,
    status,
    start_ts,
    end_ts,
    ROUND(TIMESTAMPDIFF(SECOND, start_ts, end_ts), 1) AS seconds,
    error_code
FROM insurance.audit.audit_task_execution
WHERE pipeline_run_id = (
    SELECT pipeline_run_id FROM insurance.audit.audit_task_execution
    GROUP BY pipeline_run_id ORDER BY MAX(start_ts) DESC LIMIT 1
)
ORDER BY start_ts;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 4. Source-to-target reconciliation for the latest run

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    object_id,
    source_count,
    target_count,
    variance,
    status,
    CASE WHEN status = 'MATCHED' THEN 'OK' ELSE 'INVESTIGATE' END AS verdict
FROM insurance.audit.audit_data_reconciliation
WHERE pipeline_run_id = (
    SELECT pipeline_run_id FROM insurance.audit.audit_task_execution
    GROUP BY pipeline_run_id ORDER BY MAX(start_ts) DESC LIMIT 1
)
ORDER BY object_id;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 5. DQ scorecard for the latest run â every rule, every layer

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    e.dq_rule_id,
    m.dq_layer,
    m.rule_type,
    m.severity,
    e.total_records,
    e.passed_records,
    e.failed_records,
    e.failure_percentage,
    e.execution_status,
    e.executed_at
FROM insurance.control.ctl_dq_rule_execution e
JOIN insurance.control.ctl_dq_rule_master  m USING (dq_rule_id)
WHERE e.pipeline_run_id = (
    SELECT pipeline_run_id FROM insurance.audit.audit_task_execution
    GROUP BY pipeline_run_id ORDER BY MAX(start_ts) DESC LIMIT 1
)
ORDER BY m.dq_layer, e.dq_rule_id;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 6. DQ verdict by layer â one line per gate

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    m.dq_layer,
    COUNT(*)                                                  AS rules,
    SUM(CASE WHEN e.execution_status = 'PASSED' THEN 1 ELSE 0 END) AS passed,
    SUM(CASE WHEN e.execution_status = 'FAILED' THEN 1 ELSE 0 END) AS failed,
    SUM(e.failed_records)                                     AS rows_rejected,
    ROUND(MAX(e.failure_percentage), 4)                       AS worst_pct,
    CASE
        WHEN SUM(CASE WHEN e.execution_status = 'FAILED' AND m.severity = 'CRITICAL' THEN 1 ELSE 0 END) > 0
            THEN 'STOP'
        WHEN SUM(CASE WHEN e.execution_status = 'FAILED' THEN 1 ELSE 0 END) > 0
            THEN 'CONTINUE_WITH_WARNINGS'
        ELSE 'PASS'
    END AS gate_verdict
FROM insurance.control.ctl_dq_rule_execution e
JOIN insurance.control.ctl_dq_rule_master  m USING (dq_rule_id)
WHERE e.pipeline_run_id = (
    SELECT pipeline_run_id FROM insurance.audit.audit_task_execution
    GROUP BY pipeline_run_id ORDER BY MAX(start_ts) DESC LIMIT 1
)
GROUP BY m.dq_layer
ORDER BY m.dq_layer;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 7. Failures only â what breached, and by how much

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    m.dq_layer,
    m.dq_rule_id,
    m.rule_name,
    m.severity,
    m.threshold_type,
    m.threshold_value,
    e.failed_records,
    e.failure_percentage,
    ROUND(e.failure_percentage - m.threshold_value, 4) AS over_threshold_by
FROM insurance.control.ctl_dq_rule_execution e
JOIN insurance.control.ctl_dq_rule_master  m USING (dq_rule_id)
WHERE e.pipeline_run_id = (
    SELECT pipeline_run_id FROM insurance.audit.audit_task_execution
    GROUP BY pipeline_run_id ORDER BY MAX(start_ts) DESC LIMIT 1
)
  AND e.execution_status = 'FAILED'
ORDER BY m.dq_layer, e.failure_percentage DESC;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 8. Layer counts â how many rows survived each stage of the latest run

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT 'bronze.claim'     AS layer_table, COUNT(*) AS rows FROM insurance.bronze.claim
UNION ALL
SELECT 'silver.claim',     COUNT(*) FROM insurance.silver.claim
UNION ALL
SELECT 'gold.fact_claim',  COUNT(*) FROM insurance.gold.fact_claim
UNION ALL
SELECT 'gold (certified)', COUNT(*) FROM insurance.gold.fact_claim WHERE _dq_status = 'PASSED';

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 9. Where the drops happened â silver rows by DQ status

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    _dq_status,
    COUNT(*)            AS rows,
    COUNT(DISTINCT claim_id) AS distinct_claims
FROM insurance.silver.claim
GROUP BY _dq_status
ORDER BY rows DESC;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 10. Rejected rows â bronze gate (null keys / duplicate claim_id)
--     Table exists only when that gate rejected something.

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    claim_id,
    policy_id,
    customer_id,
    loss_date,
    _quarantine_date,
    _dq_layer,
    _pipeline_run_id
FROM insurance.quarantine.bronze_claim
ORDER BY _quarantine_date DESC
LIMIT 100;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 11. Rejected rows â silver gate, with the error payload

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    claim_id,
    policy_id,
    reported_amount,
    reported_date,
    loss_date,
    _errors,
    _warnings,
    _dq_layer,
    _quarantine_date
FROM insurance.quarantine.silver_claim
ORDER BY _quarantine_date DESC
LIMIT 100;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 12. The DQ rule registry â the full rule set, by layer

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    m.dq_layer,
    m.dq_rule_id,
    m.rule_name,
    m.rule_type,
    m.column_name,
    m.rule_expression,
    m.severity,
    m.threshold_type,
    m.threshold_value,
    m.reject_action,
    m.approval_status
FROM insurance.control.ctl_dq_rule_master m
WHERE m.object_id = 'CLAIMS'
  AND m.active_flag = TRUE
ORDER BY m.dq_layer, m.dq_rule_id;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 13. Rules awaiting approval

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    dq_rule_id,
    dq_layer,
    rule_name,
    severity,
    approval_status
FROM insurance.control.ctl_dq_rule_master
WHERE approval_status <> 'APPROVED'
ORDER BY dq_layer, dq_rule_id;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 14. Lineage â which physical source feeds which target table

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    o.object_id,
    s.source_id,
    s.source_name,
    CONCAT('/Volumes/', s.storage_account, '/', s.container_name, '/', o.source_object) AS source_path,
    o.file_format,
    CONCAT(o.target_catalog, '.', o.target_schema, '.', o.target_table) AS target_table,
    o.ingestion_type,
    o.active_flag
FROM insurance.control.ctl_source_object o
JOIN insurance.control.ctl_source_system s
  ON o.source_id = s.source_id
WHERE o.active_flag = TRUE
ORDER BY o.object_id;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 15. Column mapping applied at silver

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    object_id,
    target_column,
    source_column,
    transformation_type,
    transformation_expression,
    target_datatype,
    active_flag
FROM insurance.control.ctl_column_mapping
WHERE object_id = 'CLAIMS'
ORDER BY target_column;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 16. Run history â last 20 executions, one line each
--    (task roll-up, so job runs appear even without audit_pipeline_run)

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    t.pipeline_run_id,
    COUNT(*)                                              AS tasks,
    SUM(CASE WHEN t.status = 'FAILED' THEN 1 ELSE 0 END)  AS failed_tasks,
    MIN(t.start_ts)                                       AS started,
    MAX(t.end_ts)                                         AS ended,
    ROUND(TIMESTAMPDIFF(SECOND, MIN(t.start_ts), MAX(t.end_ts)), 1) AS seconds,
    CASE WHEN SUM(CASE WHEN t.status = 'FAILED' THEN 1 ELSE 0 END) > 0
         THEN 'FAILED' ELSE 'SUCCESS' END                 AS outcome
FROM insurance.audit.audit_task_execution t
GROUP BY t.pipeline_run_id
ORDER BY MIN(t.start_ts) DESC
LIMIT 20;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 17. DQ trend â failure rate per rule across the last 10 runs

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    e.dq_rule_id,
    m.dq_layer,
    COUNT(*)                     AS runs,
    ROUND(AVG(e.failure_percentage), 4) AS avg_failure_pct,
    MAX(e.failure_percentage)    AS worst_pct,
    SUM(CASE WHEN e.execution_status = 'FAILED' THEN 1 ELSE 0 END) AS times_failed
FROM insurance.control.ctl_dq_rule_execution e
JOIN insurance.control.ctl_dq_rule_master  m USING (dq_rule_id)
WHERE e.pipeline_run_id IN (
    SELECT pipeline_run_id
    FROM insurance.audit.audit_task_execution
    GROUP BY pipeline_run_id
    ORDER BY MIN(start_ts) DESC
    LIMIT 10
)
GROUP BY e.dq_rule_id, m.dq_layer
ORDER BY times_failed DESC, avg_failure_pct DESC;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 18. Errors â anything the pipeline refused to continue past

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    pipeline_run_id,
    object_id,
    error_class,
    error_message,
    recovery_status,
    created_at
FROM insurance.audit.audit_pipeline_error
ORDER BY created_at DESC
LIMIT 50;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 19. Gold product â headline numbers

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    claim_status,
    COUNT(*)                            AS claims,
    ROUND(SUM(reported_amount), 2)      AS reported_amount,
    ROUND(SUM(approved_amount), 2)      AS approved_amount,
    ROUND(AVG(reporting_lag_days), 1)   AS avg_reporting_lag_days
FROM insurance.gold.fact_claim
WHERE _dq_status = 'PASSED'
GROUP BY claim_status
ORDER BY claims DESC;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 20. Data freshness â when each layer was last written

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT 'bronze.claim'    AS layer_table, MAX(_ingestion_timestamp) AS last_write FROM insurance.bronze.claim
UNION ALL
SELECT 'silver.claim',    MAX(_silver_load_timestamp)               FROM insurance.silver.claim
UNION ALL
SELECT 'gold.fact_claim', MAX(_gold_loaded_at)                     FROM insurance.gold.fact_claim;

-- COMMAND ----------

-- ----------------------------------------------------------------------------
-- 21. Replace-the-subquery variant â pin a specific run
--     Every query above filters on:
--       (SELECT pipeline_run_id FROM insurance.audit.audit_task_execution
     GROUP BY pipeline_run_id ORDER BY MAX(start_ts) DESC LIMIT 1)
--     Swap that for a literal when investigating a particular run, e.g.:
--       AND e.pipeline_run_id = 'PIPERUN_20261201T000000Z_JOB'

-- COMMAND ----------

-- ----------------------------------------------------------------------------
SELECT
    pipeline_run_id,
    COUNT(*) AS rule_rows
FROM insurance.control.ctl_dq_rule_execution
GROUP BY pipeline_run_id
ORDER BY pipeline_run_id DESC
LIMIT 20;