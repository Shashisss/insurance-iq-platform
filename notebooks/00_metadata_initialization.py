# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Â· Metadata initialization
# MAGIC Creates the `insurance` catalog, the eight schemas and all 35 control/audit tables with the
# MAGIC document's exact names and types. **DDL only â no seeding.** Safe to run on every pipeline run:
# MAGIC every statement is `IF NOT EXISTS`. Metadata seeding lives in `00a_seed_metadata`, which is a
# MAGIC one-time setup step, not part of the run.

# COMMAND ----------

import json as _json
from pyspark.sql import functions as F

CATALOG = "insurance"
SCHEMAS = ["control", "audit", "governance", "semantic", "bronze", "silver", "gold", "quarantine"]

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
except Exception as e:
    print(f"catalog: {type(e).__name__} â assuming it already exists ({str(e)[:90]})")
for s in SCHEMAS:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{s}")
print("catalog + schemas ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ### DDL â 35 tables, doc-exact names

# COMMAND ----------

DDL = [
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_source_system (\n  source_id STRING,\n  source_name STRING,\n  source_type STRING,\n  source_environment STRING,\n  connection_id STRING,\n  secret_scope STRING,\n  secret_key STRING,\n  storage_account STRING,\n  container_name STRING,\n  source_owner STRING,\n  active_flag BOOLEAN,\n  created_at TIMESTAMP,\n  updated_at TIMESTAMP\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_source_object (\n  object_id STRING,\n  source_id STRING,\n  source_schema STRING,\n  source_object STRING,\n  target_catalog STRING,\n  target_schema STRING,\n  target_table STRING,\n  ingestion_type STRING,\n  watermark_column STRING,\n  primary_key_columns ARRAY<STRING>,\n  partition_columns ARRAY<STRING>,\n  file_format STRING,\n  active_flag BOOLEAN,\n  load_priority INT\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_connection_config (\n  connection_id STRING,\n  connection_type STRING,\n  server_name STRING,\n  database_name STRING,\n  port INT,\n  authentication_type STRING,\n  secret_scope STRING,\n  secret_key STRING,\n  jdbc_driver STRING,\n  additional_options MAP<STRING,STRING>,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_source_schema_history (\n  schema_event_id STRING,\n  object_id STRING,\n  column_name STRING,\n  previous_data_type STRING,\n  current_data_type STRING,\n  event_type STRING,\n  detected_at TIMESTAMP,\n  approval_status STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_pipeline_master (\n  pipeline_id STRING,\n  pipeline_name STRING,\n  pipeline_type STRING,\n  source_id STRING,\n  target_layer STRING,\n  execution_type STRING,\n  notebook_path STRING,\n  wheel_entrypoint STRING,\n  schedule_type STRING,\n  max_retries INT,\n  retry_interval INT,\n  timeout_seconds INT,\n  parallel_group STRING,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_pipeline_object_map (\n  mapping_id STRING,\n  pipeline_id STRING,\n  object_id STRING,\n  execution_sequence INT,\n  dependency_object_id STRING,\n  batch_group STRING,\n  parallel_execution BOOLEAN,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_pipeline_parameters (\n  parameter_id STRING,\n  pipeline_id STRING,\n  parameter_name STRING,\n  parameter_value STRING,\n  parameter_type STRING,\n  parameter_scope STRING,\n  environment STRING,\n  override_allowed BOOLEAN,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_column_mapping (\n  mapping_id STRING,\n  object_id STRING,\n  source_column STRING,\n  target_column STRING,\n  source_datatype STRING,\n  target_datatype STRING,\n  transformation_type STRING,\n  transformation_expression STRING,\n  nullable_flag BOOLEAN,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_transformation_rules (\n  rule_id STRING,\n  rule_name STRING,\n  source_object STRING,\n  target_object STRING,\n  rule_type STRING,\n  sql_expression STRING,\n  business_description STRING,\n  execution_order INT,\n  approval_status STRING,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_incremental_load (\n  object_id STRING,\n  watermark_column STRING,\n  last_successful_watermark STRING,\n  last_successful_run_id STRING,\n  last_successful_load_ts TIMESTAMP,\n  current_run_watermark STRING,\n  load_status STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_scd_configuration (\n  object_id STRING,\n  scd_type INT,\n  business_key_columns ARRAY<STRING>,\n  effective_start_column STRING,\n  effective_end_column STRING,\n  current_record_flag STRING,\n  hash_columns ARRAY<STRING>,\n  delete_handling STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_dq_rule_master (\n  dq_rule_id STRING,\n  rule_name STRING,\n  object_id STRING,\n  column_name STRING,\n  rule_type STRING,\n  rule_expression STRING,\n  severity STRING,\n  threshold_type STRING,\n  threshold_value DECIMAL(18,4),\n  reject_action STRING,\n  active_flag BOOLEAN,\n  approval_status STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.governance.ctl_data_owner (\n  data_product_id STRING,\n  business_domain STRING,\n  business_owner STRING,\n  technical_owner STRING,\n  data_steward STRING,\n  support_group STRING,\n  sla_minutes INT\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.governance.ctl_data_classification (\n  object_id STRING,\n  column_name STRING,\n  classification STRING,\n  contains_pii BOOLEAN,\n  contains_phi BOOLEAN,\n  masking_policy STRING,\n  retention_period_days INT,\n  approval_status STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.governance.ctl_business_glossary (\n  term_id STRING,\n  business_term STRING,\n  business_definition STRING,\n  business_domain STRING,\n  synonyms ARRAY<STRING>,\n  example STRING,\n  owner STRING,\n  approval_status STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.governance.ctl_governance_tags (\n  tag_id STRING,\n  object_id STRING,\n  column_name STRING,\n  tag_name STRING,\n  tag_value STRING,\n  applied_by STRING,\n  approval_status STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.semantic.ctl_semantic_domain (\n  domain_id STRING,\n  domain_name STRING,\n  domain_description STRING,\n  business_owner STRING,\n  default_catalog STRING,\n  default_schema STRING,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.semantic.ctl_semantic_entity (\n  entity_id STRING,\n  domain_id STRING,\n  entity_name STRING,\n  entity_description STRING,\n  physical_catalog STRING,\n  physical_schema STRING,\n  physical_table STRING,\n  grain_definition STRING,\n  primary_key ARRAY<STRING>,\n  certified_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.semantic.ctl_semantic_relationship (\n  relationship_id STRING,\n  source_entity_id STRING,\n  target_entity_id STRING,\n  source_join_column STRING,\n  target_join_column STRING,\n  relationship_type STRING,\n  cardinality STRING,\n  join_type STRING,\n  approved_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.semantic.ctl_semantic_measure (\n  measure_id STRING,\n  domain_id STRING,\n  measure_name STRING,\n  business_definition STRING,\n  sql_expression STRING,\n  aggregation_type STRING,\n  format_string STRING,\n  unit STRING,\n  synonyms ARRAY<STRING>,\n  owner STRING,\n  approval_status STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.semantic.ctl_semantic_dimension (\n  dimension_id STRING,\n  entity_id STRING,\n  dimension_name STRING,\n  physical_column STRING,\n  business_description STRING,\n  display_name STRING,\n  synonyms ARRAY<STRING>,\n  hierarchy_name STRING,\n  filter_expression STRING,\n  approved_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.semantic.ctl_genie_agent_config (\n  genie_id STRING,\n  genie_name STRING,\n  domain_id STRING,\n  description STRING,\n  catalog_name STRING,\n  schema_name STRING,\n  warehouse_id STRING,\n  table_allowlist ARRAY<STRING>,\n  instruction_text STRING,\n  benchmark_suite_id STRING,\n  owner STRING,\n  active_flag BOOLEAN,\n  configuration_version STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.semantic.ctl_genie_trusted_asset (\n  asset_id STRING,\n  genie_id STRING,\n  asset_type STRING,\n  asset_name STRING,\n  asset_definition STRING,\n  approval_status STRING,\n  version STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_agent_registry (\n  agent_id STRING,\n  agent_name STRING,\n  agent_type STRING,\n  agent_description STRING,\n  agent_endpoint STRING,\n  model_endpoint STRING,\n  framework STRING,\n  input_schema STRING,\n  output_schema STRING,\n  max_iterations INT,\n  timeout_seconds INT,\n  active_flag BOOLEAN,\n  version STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_agent_tool_registry (\n  tool_id STRING,\n  agent_id STRING,\n  tool_name STRING,\n  tool_type STRING,\n  tool_endpoint STRING,\n  input_parameters STRING,\n  permission_scope STRING,\n  approval_required BOOLEAN,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_agent_execution_log (\n  agent_run_id STRING,\n  agent_id STRING,\n  business_request STRING,\n  execution_status STRING,\n  input_payload STRING,\n  output_payload STRING,\n  model_endpoint STRING,\n  token_usage BIGINT,\n  execution_duration BIGINT,\n  started_at TIMESTAMP,\n  completed_at TIMESTAMP\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_agent_approval (\n  approval_id STRING,\n  agent_run_id STRING,\n  proposed_action STRING,\n  proposed_configuration STRING,\n  approval_status STRING,\n  reviewed_by STRING,\n  reviewed_at TIMESTAMP,\n  comments STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_pipeline_dependency (\n  dependency_id STRING,\n  pipeline_id STRING,\n  depends_on_pipeline_id STRING,\n  dependency_type STRING,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_execution_calendar (\n  calendar_id STRING,\n  pipeline_id STRING,\n  execution_day STRING,\n  start_time STRING,\n  end_time STRING,\n  timezone STRING,\n  holiday_calendar STRING,\n  active_flag BOOLEAN\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_dq_rule_execution (\n  dq_execution_id STRING,\n  dq_rule_id STRING,\n  pipeline_run_id STRING,\n  object_id STRING,\n  total_records BIGINT,\n  passed_records BIGINT,\n  failed_records BIGINT,\n  failure_percentage DECIMAL(10,4),\n  execution_status STRING,\n  executed_at TIMESTAMP\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.control.ctl_dq_approval (\n  approval_id STRING,\n  dq_rule_id STRING,\n  proposed_by_agent STRING,\n  reviewed_by STRING,\n  approval_status STRING,\n  approval_comments STRING,\n  approved_at TIMESTAMP\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.audit.audit_pipeline_run (\n  pipeline_run_id STRING,\n  pipeline_id STRING,\n  environment STRING,\n  status STRING,\n  started_at TIMESTAMP,\n  completed_at TIMESTAMP,\n  triggered_by STRING,\n  source_count BIGINT,\n  target_count BIGINT\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.audit.audit_task_execution (\n  task_run_id STRING,\n  pipeline_run_id STRING,\n  task_name STRING,\n  object_id STRING,\n  status STRING,\n  start_ts TIMESTAMP,\n  end_ts TIMESTAMP,\n  retry_count INT,\n  error_code STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.audit.audit_data_reconciliation (\n  recon_id STRING,\n  pipeline_run_id STRING,\n  object_id STRING,\n  source_count BIGINT,\n  target_count BIGINT,\n  source_amount DECIMAL(18,4),\n  target_amount DECIMAL(18,4),\n  variance DECIMAL(18,4),\n  status STRING\n) USING DELTA',
    'CREATE TABLE IF NOT EXISTS insurance.audit.audit_pipeline_error (\n  error_id STRING,\n  pipeline_run_id STRING,\n  task_run_id STRING,\n  object_id STRING,\n  error_class STRING,\n  error_message STRING,\n  stack_trace_ref STRING,\n  recovery_status STRING,\n  created_at TIMESTAMP\n) USING DELTA',
]

for _stmt in DDL:
    spark.sql(_stmt)

# documented extension: the blueprint has no layer column, but DQ runs at every layer
try:
    spark.sql(f"ALTER TABLE {CATALOG}.control.ctl_dq_rule_master ADD COLUMN dq_layer STRING")
    print("added ctl_dq_rule_master.dq_layer")
except Exception as e:
    print("dq_layer already present")

made = sorted(t.name for s in ["control", "audit", "governance", "semantic"]
              for t in spark.catalog.listTables(f"{CATALOG}.{s}"))
print(f"{len(made)} control/audit/governance/semantic tables")
