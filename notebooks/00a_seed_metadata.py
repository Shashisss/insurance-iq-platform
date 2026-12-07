# Databricks notebook source
# MAGIC %md
# MAGIC # 00a Â· Seed metadata  (run once)
# MAGIC Writes the control metadata the pipeline needs: source system and connection, the CLAIMS source
# MAGIC object, the pipeline registration, and the 17-rule DQ library (5 bronze / 7 silver / 5 gold)
# MAGIC with their approvals.
# MAGIC
# MAGIC **Not part of the job.** Run it once on a new catalog, or deliberately when you want to reset the
# MAGIC registry to the seeded baseline. It deletes by key then inserts, so any hand-edited metadata is lost.
# MAGIC
# MAGIC The pipeline run id no longer comes from here â job runs use `{{job.run_id}}`.

# COMMAND ----------

import json as _json
from pyspark.sql import functions as F

CATALOG = "insurance"

# COMMAND ----------

def seed(fqn_name, df, where):
    spark.sql(f"DELETE FROM {fqn_name} WHERE {where}")
    df.write.mode("append").saveAsTable(fqn_name)
    return spark.table(fqn_name).count()

sys_df = spark.createDataFrame([(
    "SRC_INSURANCE_POC", "Insurance POC landing", "FILE", "PROD", "CONN_VOLUME_01", None, None,
    "insurance", "bronze", "shashi.sagwan@visionet.com", True,
)], """source_id string, source_name string, source_type string, source_environment string,
      connection_id string, secret_scope string, secret_key string, storage_account string,
      container_name string, source_owner string, active_flag boolean""") \
    .withColumn("created_at", F.current_timestamp()).withColumn("updated_at", F.current_timestamp())
print("ctl_source_system:", seed(f"{CATALOG}.control.ctl_source_system", sys_df, "source_id='SRC_INSURANCE_POC'"))

con_df = spark.createDataFrame([(
    "CONN_VOLUME_01", "UC_VOLUME", None, "insurancepoc", None, "VOLUME_PATH", None, None, None, None, True,
)], """connection_id string, connection_type string, server_name string, database_name string, port int,
      authentication_type string, secret_scope string, secret_key string, jdbc_driver string,
      additional_options map<string,string>, active_flag boolean""")
print("ctl_connection_config:", seed(f"{CATALOG}.control.ctl_connection_config", con_df, "connection_id='CONN_VOLUME_01'"))

obj_df = spark.createDataFrame([(
    "CLAIMS", "SRC_INSURANCE_POC", "landing", "landing/claims.csv", CATALOG, "bronze", "claim",
    "FULL", None, ["claim_id"], None, "CSV", True, 1,
)], """object_id string, source_id string, source_schema string, source_object string, target_catalog string,
      target_schema string, target_table string, ingestion_type string, watermark_column string,
      primary_key_columns array<string>, partition_columns array<string>, file_format string,
      active_flag boolean, load_priority int""")
print("ctl_source_object:", seed(f"{CATALOG}.control.ctl_source_object", obj_df, "object_id='CLAIMS'"))

pm_df = spark.createDataFrame([(
    "PL_CLAIMS_E2E", "Claims end-to-end pipeline", "BATCH", "SRC_INSURANCE_POC", "GOLD", "NOTEBOOK",
    "/src/pipeline/run_pipeline", None, "ON_DEMAND", 2, 300, 3600, "DEFAULT", True,
)], """pipeline_id string, pipeline_name string, pipeline_type string, source_id string, target_layer string,
      execution_type string, notebook_path string, wheel_entrypoint string, schedule_type string,
      max_retries int, retry_interval int, timeout_seconds int, parallel_group string, active_flag boolean""")
print("ctl_pipeline_master:", seed(f"{CATALOG}.control.ctl_pipeline_master", pm_df, "pipeline_id='PL_CLAIMS_E2E'"))

pom_df = spark.createDataFrame([(
    "POM_CLAIMS_01", "PL_CLAIMS_E2E", "CLAIMS", 1, None, "B1", False, True,
)], """mapping_id string, pipeline_id string, object_id string, execution_sequence int,
      dependency_object_id string, batch_group string, parallel_execution boolean, active_flag boolean""")
print("ctl_pipeline_object_map:", seed(f"{CATALOG}.control.ctl_pipeline_object_map", pom_df, "mapping_id='POM_CLAIMS_01'"))

par_df = spark.createDataFrame([(
    "PARAM_ENV", "PL_CLAIMS_E2E", "environment", "DEV", "STRING", "ENVIRONMENT", "DEV", True, True,
)], """parameter_id string, pipeline_id string, parameter_name string, parameter_value string,
      parameter_type string, parameter_scope string, environment string, override_allowed boolean,
      active_flag boolean""")
print("ctl_pipeline_parameters:", seed(f"{CATALOG}.control.ctl_pipeline_parameters", par_df, "parameter_id='PARAM_ENV'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### DQ rules â five generic functions, three layers

# COMMAND ----------

RULES = [
    # bronze: did the data arrive intact?
    ("B01", "claim_id present",            "BRONZE", "claim_id",        "NOT_NULL",   None,                      "CRITICAL", 0.0,  "QUARANTINE"),
    ("B02", "policy_id present",           "BRONZE", "policy_id",       "NOT_NULL",   None,                      "HIGH",     0.0,  "QUARANTINE"),
    ("B03", "customer_id present",         "BRONZE", "customer_id",     "NOT_NULL",   None,                      "HIGH",     0.0,  "QUARANTINE"),
    ("B04", "one row per claim in landing","BRONZE", "claim_id",        "UNIQUE",     None,                      "CRITICAL", 0.0,  "QUARANTINE"),
    ("B05", "loss_date present",           "BRONZE", "loss_date",       "NOT_NULL",   None,                      "MEDIUM",   0.0,  "QUARANTINE"),
    # silver: is the business content valid?
    ("S01", "claim_id format",             "SILVER", "claim_id",        "REGEX",      "^CLM[0-9]{8}$",           "CRITICAL", 0.1,  "QUARANTINE"),
    ("S02", "reported_amount not negative","SILVER", "reported_amount", "IN_RANGE",   "0,1000000000",            "HIGH",     1.0,  "QUARANTINE"),
    ("S03", "approved_amount not negative","SILVER", "approved_amount", "IN_RANGE",   "-0.01,1000000000",        "MEDIUM",   5.0,  "WARN"),
    ("S04", "reported after loss",         "SILVER", "reported_date",   "EXPRESSION", "reported_date >= loss_date", "HIGH",  0.5,  "QUARANTINE"),
    ("S05", "known claim_type",            "SILVER", "claim_type",      "IN_LIST",    "Collision,Death Benefit,Disability,Fire,Liability,Medical,Property Damage,Theft,Water Damage,Workers Compensation", "LOW", 5.0, "WARN"),
    ("S07", "known claim_status",          "SILVER", "claim_status",    "IN_LIST",    "Approved,Closed,Denied,Open,Paid,Under Review", "LOW", 5.0, "WARN"),
    ("S06", "closed after reported",       "SILVER", "closed_date",     "EXPRESSION", "closed_date IS NULL OR closed_date >= reported_date", "LOW", 5.0, "WARN"),
    # gold: is the product trustworthy?
    ("G01", "grain is one row per claim",  "GOLD",   "claim_id",        "UNIQUE",     None,                      "CRITICAL", 0.0,  "WARN"),
    ("G02", "no orphan claims",            "GOLD",   "customer_id",     "NOT_NULL",   None,                      "CRITICAL", 0.0,  "WARN"),
    ("G03", "amounts remain non-negative", "GOLD",   "approved_amount", "IN_RANGE",   "-0.01,1000000000",        "HIGH",     0.0,  "WARN"),
    ("G04", "product is not empty",        "GOLD",   "claim_id",        "ROW_COUNT",  "900",                     "CRITICAL", 0.0,  "WARN"),
    ("G05", "product is fresh",            "GOLD",   "_gold_loaded_at", "FRESHNESS",  "_gold_loaded_at,1",       "LOW",      0.0,  "WARN"),
]

rule_rows = [(f"DQL{lid}", name, "CLAIMS", col, rtype, expr, sev, "PERCENTAGE", thr, act, True, "APPROVED", layer)
             for lid, name, layer, col, rtype, expr, sev, thr, act in RULES]
rule_df = spark.createDataFrame(rule_rows, """dq_rule_id string, rule_name string, object_id string,
    column_name string, rule_type string, rule_expression string, severity string, threshold_type string,
    threshold_value double, reject_action string, active_flag boolean, approval_status string,
    dq_layer string""").withColumn("threshold_value", F.col("threshold_value").cast("decimal(10,4)"))
print("ctl_dq_rule_master:", seed(f"{CATALOG}.control.ctl_dq_rule_master", rule_df, "object_id='CLAIMS'"))

appr = [(f"APR_DQL{lid}", f"DQL{lid}", "metadata_agent", "shashi.sagwan@visionet.com", "APPROVED",
         "generic rule library", None) for lid, *_ in RULES]
appr_df = spark.createDataFrame(appr, """approval_id string, dq_rule_id string, proposed_by_agent string,
    reviewed_by string, approval_status string, approval_comments string, approved_at timestamp""") \
    .withColumn("approved_at", F.current_timestamp())
print("ctl_dq_approval:", seed(f"{CATALOG}.control.ctl_dq_approval", appr_df, "approval_id LIKE 'APR_%'"))

spark.sql(f"SELECT dq_layer, count(*) rules FROM {CATALOG}.control.ctl_dq_rule_master GROUP BY dq_layer ORDER BY dq_layer").show()
print("SEED COMPLETE")
