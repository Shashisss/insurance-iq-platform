# src/audit/writer.py
"""Every operational fact the pipeline records."""
import uuid

from pyspark.sql import functions as F

from common.config import AUD
from common.identifiers import now
from common.spark import spark as _spark


def audit_run_open(pipeline_run_id, pipeline_id, environment="DEV", triggered_by="manual"):
    spark = _spark()
    spark.createDataFrame(
        [(pipeline_run_id, pipeline_id, environment, "RUNNING", now(), None, triggered_by, 0, 0)],
        "pipeline_run_id string, pipeline_id string, environment string, status string, started_at timestamp, "
        "completed_at timestamp, triggered_by string, source_count long, target_count long",
    ).write.mode("append").saveAsTable(f"{AUD}.audit_pipeline_run")


def audit_run_close(pipeline_run_id, status, source_count, target_count):
    spark = _spark()
    spark.sql(f"""
        UPDATE {AUD}.audit_pipeline_run
        SET status='{status}', completed_at=current_timestamp(),
            source_count={int(source_count)}, target_count={int(target_count)}
        WHERE pipeline_run_id='{pipeline_run_id}'""")


def audit_task(pipeline_run_id, task_name, object_id, status, start_ts, error_code=None):
    spark = _spark()
    spark.createDataFrame(
        [(str(uuid.uuid4()), pipeline_run_id, task_name, object_id, status, start_ts, now(), 0, error_code)],
        "task_run_id string, pipeline_run_id string, task_name string, object_id string, status string, "
        "start_ts timestamp, end_ts timestamp, retry_count int, error_code string",
    ).write.mode("append").saveAsTable(f"{AUD}.audit_task_execution")


def audit_recon(pipeline_run_id, object_id, source_count, target_count):
    spark = _spark()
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
    spark = _spark()
    spark.createDataFrame(
        [(str(uuid.uuid4()), pipeline_run_id, None, object_id, type(exc).__name__, str(exc)[:2000],
          None, "OPEN", now())],
        "error_id string, pipeline_run_id string, task_run_id string, object_id string, error_class string, "
        "error_message string, stack_trace_ref string, recovery_status string, created_at timestamp",
    ).write.mode("append").saveAsTable(f"{AUD}.audit_pipeline_error")
