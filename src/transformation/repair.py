"""Inline repair for the silver stage.

When a mapped column has disappeared, the stage has two options: stop, or heal itself. It may heal
only when the column is referenced by no Gold product and no measure â anything else is a decision.

Every repair is written to `control.ctl_incident_recovery`, so an inline fix leaves the same trail as
an out-of-band one.
"""
import uuid

from pyspark.sql import functions as F

from common.config import CTL


def orphans(spark, object_id):
    """Active mappings whose source column is no longer in the landed table."""
    tgt = (spark.table(f"{CTL}.ctl_source_object")
                .filter(F.col("object_id") == object_id)
                .select("target_schema", "target_table").collect())
    if not tgt:
        return []
    table = f"insurance.{tgt[0]['target_schema']}.{tgt[0]['target_table']}"
    try:
        cols = {c.lower() for c in spark.table(table).columns}
    except Exception:
        return []
    maps = (spark.table(f"{CTL}.ctl_column_mapping")
                 .filter((F.col("object_id") == object_id) & (F.col("active_flag") == True))
                 .select("mapping_id", "source_column", "target_column").collect())
    return [(m["mapping_id"], m["source_column"], m["target_column"]) for m in maps
            if (m["source_column"] or "").lower() not in cols]


def referenced_downstream(spark, column):
    """True when a Gold product or a published/defined measure still needs this column."""
    g = spark.sql(f"""
        SELECT COUNT(*) FROM insurance.information_schema.columns
        WHERE table_schema = 'gold' AND lower(column_name) = '{column.lower()}'
    """).collect()[0][0]
    m = spark.sql(f"""
        SELECT COUNT(*) FROM insurance.semantic.ctl_semantic_measure
        WHERE contains(lower(sql_expression), '{column.lower()}')
    """).collect()[0][0]
    return (g + m) > 0


def repair(spark, object_id, run_id, dry_run=False):
    """Deactivate the safe orphans. Returns what was fixed and what was refused."""
    out = {"deactivated": [], "blocked": []}
    for mapping_id, column, target in orphans(spark, object_id):
        # a rename looks like a drop; the target name is what downstream actually holds
        if referenced_downstream(spark, column) or referenced_downstream(spark, target or ""):
            out["blocked"].append((mapping_id, column))
            continue
        if not dry_run:
            spark.sql(f"""
                UPDATE {CTL}.ctl_column_mapping SET active_flag = false
                 WHERE mapping_id = '{mapping_id}'
            """)
            (spark.createDataFrame(
                [(f"REC_{uuid.uuid4().hex[:8].upper()}", run_id, "INLINE_ORPHAN",
                  "deactivate_orphan_mapping", object_id,
                  f"deactivated {mapping_id} for dropped column {column}", "APPLIED")],
                "recovery_id string, run_id string, fingerprint string, action string, object_id string, "
                "detail string, outcome string")
             .withColumn("created_at", F.current_timestamp())
             .write.mode("append").saveAsTable(f"{CTL}.ctl_incident_recovery"))
        out["deactivated"].append((mapping_id, column))
    return out
