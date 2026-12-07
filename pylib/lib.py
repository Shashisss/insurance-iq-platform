# Databricks notebook source
# MAGIC %md
# MAGIC # Framework - lib
# MAGIC Reusable metadata, audit and IO helpers. Loaded with `%run ../framework/lib`. No side effects.

import json
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

CATALOG = "insurance"
CTL = f"{CATALOG}.control"
AUD = f"{CATALOG}.audit"
BRZ = f"{CATALOG}.bronze"
SLV = f"{CATALOG}.silver"
GLD = f"{CATALOG}.gold"
QRN = f"{CATALOG}.quarantine"


def now():
    return datetime.now(timezone.utc)


def rid(prefix):
    return f"{prefix}_{now().strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6].upper()}"


def source_context(object_id):
    rows = (spark.table(f"{CTL}.ctl_source_object")
                 .filter((F.col("object_id") == object_id) & (F.col("active_flag") == F.lit(True)))
                 .limit(2).collect())
    if len(rows) != 1:
        raise ValueError(f"expected one active object_id={object_id!r}, found {len(rows)}")
    cfg = rows[0].asDict(recursive=True)
    sys_rows = (spark.table(f"{CTL}.ctl_source_system")
                     .filter((F.col("source_id") == cfg["source_id"]) & (F.col("active_flag") == F.lit(True)))
                     .limit(2).collect())
    if len(sys_rows) != 1:
        raise ValueError(f"source system {cfg['source_id']!r} not found or inactive")
    s = sys_rows[0].asDict(recursive=True)
    cfg["source"] = s
    cfg["source_path"] = f"/Volumes/{s['storage_account']}/{s['container_name']}/{cfg['source_object']}"
    cfg["target_fqn"] = f"{cfg['target_catalog']}.{cfg['target_schema']}.{cfg['target_table']}"
    return cfg


# -- audit -------------------------------------------------------------------

def audit_run_open(pipeline_run_id, pipeline_id, environment="DEV", triggered_by="manual"):
    spark.createDataFrame(
        [(pipeline_run_id, pipeline_id, environment, "RUNNING", now(), None, triggered_by, 0, 0)],
        "pipeline_run_id string, pipeline_id string, environment string, status string, started_at timestamp, "
        "completed_at timestamp, triggered_by string, source_count long, target_count long",
    ).write.mode("append").saveAsTable(f"{AUD}.audit_pipeline_run")


def audit_run_close(pipeline_run_id, status, source_count, target_count):
    spark.sql(f"""
        UPDATE {AUD}.audit_pipeline_run
        SET status='{status}', completed_at=current_timestamp(),
            source_count={int(source_count)}, target_count={int(target_count)}
        WHERE pipeline_run_id='{pipeline_run_id}'""")


def audit_task(pipeline_run_id, task_name, object_id, status, start_ts, error_code=None):
    spark.createDataFrame(
        [(str(uuid.uuid4()), pipeline_run_id, task_name, object_id, status, start_ts, now(), 0, error_code)],
        "task_run_id string, pipeline_run_id string, task_name string, object_id string, status string, "
        "start_ts timestamp, end_ts timestamp, retry_count int, error_code string",
    ).write.mode("append").saveAsTable(f"{AUD}.audit_task_execution")


def audit_recon(pipeline_run_id, object_id, source_count, target_count):
    status = "MATCHED" if int(source_count) == int(target_count) else "MISMATCH"
    df = spark.createDataFrame(
        [(str(uuid.uuid4()), pipeline_run_id, object_id, int(source_count), int(target_count),
          0.0, 0.0, float(int(target_count) - int(source_count)), status)],
        "recon_id string, pipeline_run_id string, object_id string, source_count long, target_count long, "
        "source_amount double, target_amount double, variance double, status string")
    for c in ("source_amount", "target_amount", "variance"):
        df = df.withColumn(c, F.col(c).cast("decimal(18,4)"))
    df.write.mode("append").saveAsTable(f"{AUD}.audit_data_reconciliation")
    return status


def audit_error(pipeline_run_id, task_name, object_id, exc):
    spark.createDataFrame(
        [(str(uuid.uuid4()), pipeline_run_id, None, object_id, type(exc).__name__, str(exc)[:2000],
          None, "OPEN", now())],
        "error_id string, pipeline_run_id string, task_run_id string, object_id string, error_class string, "
        "error_message string, stack_trace_ref string, recovery_status string, created_at timestamp",
    ).write.mode("append").saveAsTable(f"{AUD}.audit_pipeline_error")


# -- io ----------------------------------------------------------------------

def save(df, target_fqn, mode="overwrite"):
    (df.write.format("delta").mode(mode)
       .option("overwriteSchema", True) .saveAsTable(target_fqn))
    return target_fqn


def write_delta(df, target_fqn, mode="overwrite"):
    return save(df, target_fqn, mode)
