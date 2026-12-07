# src/metadata/reader.py
"""Reads the control metadata that tells the pipeline what to process."""
from pyspark.sql import functions as F

from common.spark import spark as _spark
from common.config import CTL, BRZ, SLV, GLD, QRN


def source_context(object_id):
    """Resolve an object_id into a full ingestion config from control metadata."""
    spark = _spark()
    rows = (spark.table(f"{CTL}.ctl_source_object")
                 .filter((F.col("object_id") == object_id) & (F.col("active_flag") == F.lit(True)))
                 .limit(2).collect())
    if len(rows) != 1:
        raise ValueError(f"expected exactly one active object_id={object_id!r}, found {len(rows)}")
    cfg = rows[0].asDict(recursive=True)

    sys_rows = (spark.table(f"{CTL}.ctl_source_system")
                     .filter((F.col("source_id") == cfg["source_id"]) & (F.col("active_flag") == F.lit(True)))
                     .limit(2).collect())
    if len(sys_rows) != 1:
        raise ValueError(f"source system {cfg['source_id']!r} not found or not active")
    s = sys_rows[0].asDict(recursive=True)
    cfg["source"] = s
    cfg["source_kind"] = (cfg.get("source_kind") or "FILE").upper()
    if cfg["source_kind"] == "TABLE":
        cfg["source_path"] = None
        cfg["source_fqn"] = f"{cfg['source_schema']}.bronze.{cfg['source_object']}"
    else:
        cfg["source_path"] = f"/Volumes/{s['storage_account']}/{s['container_name']}/{cfg['source_object']}"
        cfg["source_fqn"] = None
    cfg["target_fqn"] = f"{cfg['target_catalog']}.{cfg['target_schema']}.{cfg['target_table']}"
    return cfg
