# Databricks notebook source
# MAGIC %md
# MAGIC # Framework - dq
# MAGIC Eight generic, parameterised checks - the whole rule library is these functions applied through
# MAGIC metadata, at every layer. No bespoke function per rule.
# MAGIC
# MAGIC | generic function | configured by | scope |
# MAGIC |---|---|---|
# MAGIC | `not_null` | column | row |
# MAGIC | `unique` | column(s) | row |
# MAGIC | `in_range` | column + `min,max` | row |
# MAGIC | `regex` | column + pattern | row |
# MAGIC | `in_list` | column + `a,b,c` | row |
# MAGIC | `expression` | column + predicate | row |
# MAGIC | `freshness` | column + `max_days` | table |
# MAGIC | `row_count` | `min_rows` or `<fqn>` to match | table |

import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# pull shared helpers from the framework lib module
import lib as _lib  # same folder, plain module import
globals().update({k: v for k, v in vars(_lib).items() if not k.startswith("_")})

ROW_CHECKS = {"NOT_NULL", "UNIQUE", "IN_RANGE", "REGEX", "IN_LIST", "EXPRESSION"}
TABLE_CHECKS = {"FRESHNESS", "ROW_COUNT"}


def _sql_check(predicate, msg):
    return {"function": "sql_expression", "arguments": {"expression": predicate, "msg": msg}}


def compile_row_check(rule):
    """metadata row -> DQX check body. Eight functions total, chosen by rule_type."""
    rt = (rule["rule_type"] or "").upper()
    col = rule["column_name"]
    expr = (rule["rule_expression"] or "").strip()
    msg = rule["rule_name"]

    if rt == "NOT_NULL":
        return {"function": "is_not_null", "arguments": {"column": col}}
    if rt == "UNIQUE":
        cols = [c.strip() for c in (expr or col).split(",") if c.strip()]
        return {"function": "is_unique", "arguments": {"columns": cols}}
    if rt == "IN_RANGE":
        lo, hi = [x.strip() for x in expr.split(",")][:2]
        def _bound(v):
            f = float(v)
            return int(f) if f.is_integer() else str(f)
        return {"function": "is_in_range",
                "arguments": {"column": col, "min_limit": _bound(lo), "max_limit": _bound(hi)}}
    if rt == "REGEX":
        return _sql_check(f"{col} RLIKE '{expr}'", msg)
    if rt == "IN_LIST":
        vals = ", ".join("'%s'" % v.strip() for v in expr.split(",") if v.strip())
        return _sql_check(f"{col} IN ({vals})", msg)
    if rt == "EXPRESSION":
        return _sql_check(expr, msg)
    raise ValueError(f"{rule['dq_rule_id']}: unsupported row rule_type {rt!r}")


def load_rules(layer, object_id):
    return [r.asDict(recursive=True) for r in
            spark.table(f"{CTL}.ctl_dq_rule_master")
                 .filter((F.col("object_id") == object_id)
                         & (F.col("dq_layer") == layer)
                         & (F.col("active_flag") == F.lit(True))
                         & (F.col("approval_status") == "APPROVED"))
                 .orderBy("dq_rule_id").collect()]


def _table_check(rule, df, context):
    """Table-scope checks return (failed_records, total_records)."""
    rt = (rule["rule_type"] or "").upper()
    expr = (rule["rule_expression"] or "").strip()
    n = df.count()
    if rt == "ROW_COUNT":
        if expr.count(".") >= 2:                     # match another table's row count
            other = spark.table(expr).count()
            return (abs(n - other), n)
        return (0 if n >= int(float(expr or 0)) else max(int(float(expr or 0)) - n, 1), n)
    if rt == "FRESHNESS":
        col, days = [x.strip() for x in expr.split(",")][:2]
        newest = df.agg(F.max(F.col(col))).collect()[0][0]
        if newest is None:
            return (1, n)
        age = (datetime.now(timezone.utc) - newest.replace(tzinfo=timezone.utc)).total_seconds() / 86400
        return (0 if age <= float(days) else 1, n)
    raise ValueError(f"{rule['dq_rule_id']}: unsupported table rule_type {rt!r}")


def run_layer(df, layer, object_id, run_id, table_fqn, mode="apply", fail_on_critical=True,
              quarantine_fqn=None):
    """Apply the layer's approved rules. Returns (verdict, scorecard rows)."""
    rules = load_rules(layer, object_id)
    if not rules:
        print(f"no {layer} rules for {object_id} - layer passes by default")
        return {"layer": layer, "verdict": "NO_RULES", "total": df.count(), "failed": 0}, []

    row_rules = [r for r in rules if (r["rule_type"] or "").upper() in ROW_CHECKS]
    tbl_rules = [r for r in rules if (r["rule_type"] or "").upper() in TABLE_CHECKS]
    unknown = [r["dq_rule_id"] for r in rules
               if (r["rule_type"] or "").upper() not in ROW_CHECKS | TABLE_CHECKS]
    if unknown:
        raise ValueError(f"unsupported rule types: {unknown}")

    bad_thr = sorted({(r["threshold_type"] or "PERCENTAGE").upper() for r in rules} - {"PERCENTAGE"})
    if bad_thr:
        raise ValueError(f"threshold_type not supported yet: {bad_thr} (PERCENTAGE only)")

    checked = None
    if row_rules:
        from databricks.labs.dqx.engine import DQEngine
        from databricks.sdk import WorkspaceClient
        checks = [{
            "criticality": "error" if (r["reject_action"] or "WARN").upper() in ("QUARANTINE", "REJECT") else "warn",
            "check": compile_row_check(r),
            "name": r["dq_rule_id"],
        } for r in row_rules]
        checked = DQEngine(WorkspaceClient()).apply_checks_by_metadata(df=df, checks=checks).cache()

    base = checked if checked is not None else df
    has_error = (F.size(F.coalesce(F.col("_errors"), F.array())) > 0
                 if "_errors" in base.columns else F.lit(False))
    total = base.count()
    rejected = base.filter(has_error).count() if "_errors" in base.columns else 0

    issues = (F.explode(F.concat(F.coalesce(F.col("_errors"), F.array()),
                                 F.coalesce(F.col("_warnings"), F.array()))).alias("e"))
    hits = {}
    if "_errors" in base.columns:
        hits = {r["dq_rule_id"]: int(r["n"]) for r in
                base.select(issues).groupBy(F.col("e.name").alias("dq_rule_id"))
                    .agg(F.count("*").alias("n")).collect()}

    rows, critical_fail, scorecard = [], [], []
    for r in rules:
        rid_ = r["dq_rule_id"]
        if rid_ in hits or (r["rule_type"] or "").upper() in ROW_CHECKS:
            failed, scope_total = hits.get(rid_, 0), total
        else:
            failed, scope_total = _table_check(r, base, {})
        pct = (failed / scope_total * 100) if scope_total else 0.0
        ok = pct <= float(r["threshold_value"] or 0)
        status = "PASSED" if ok else "FAILED"
        if not ok and (r["severity"] or "").upper() == "CRITICAL":
            critical_fail.append(rid_)
        rows.append((str(uuid.uuid4()), rid_, run_id, object_id, scope_total,
                     scope_total - failed, failed, round(pct, 4), status, now()))
        scorecard.append({"layer": layer, "rule": rid_, "type": r["rule_type"],
                          "severity": r["severity"], "failed": failed,
                          "pct": round(pct, 4), "status": status,
                          "name": r["rule_name"]})
        print(f"  {rid_:<6} {r['rule_type']:<12} {status:<7} {failed:>4} failed ({pct:>6.2f}%)")

    verdict = "FAILED" if critical_fail else ("PASSED_WITH_WARNINGS" if any(s["status"] == "FAILED" for s in scorecard) else "PASSED")

    if mode == "apply":
        schema = ("dq_execution_id string, dq_rule_id string, pipeline_run_id string, object_id string, "
                  "total_records long, passed_records long, failed_records long, failure_percentage double, "
                  "execution_status string, executed_at timestamp")
        exec_df = spark.createDataFrame(rows, schema)
        spark.sql(f"DELETE FROM {CTL}.ctl_dq_rule_execution "
                  f"WHERE object_id='{object_id}' AND pipeline_run_id='{run_id}' AND dq_rule_id IN "
                  f"({','.join(repr(r['dq_rule_id']) for r in rules)})")
        exec_df.withColumn("failure_percentage", F.col("failure_percentage").cast("decimal(10,4)")) \
               .write.mode("append").saveAsTable(f"{CTL}.ctl_dq_rule_execution")

        if "_errors" in base.columns:
            if rejected and quarantine_fqn:
                (base.filter(has_error)
                     .withColumn("_quarantine_date", F.current_date())
                     .withColumn("_dq_layer", F.lit(layer))
                     .withColumn("_pipeline_run_id", F.lit(run_id))
                     .write.mode("overwrite").option("overwriteSchema", "true")
                     .saveAsTable(quarantine_fqn))

            base0 = base.drop("_dq_status") if "_dq_status" in base.columns else base
            stamped = (base0
                       .withColumn("_dq_status",
                                   F.when(F.size(F.coalesce(F.col("_errors"), F.array())) > 0,
                                          F.lit("REJECTED")).otherwise(F.lit("PASSED")))
                       .drop("_errors", "_warnings"))
            stamped.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_fqn)



    print(f"{layer}: {verdict} - {total:,} rows - {rejected:,} rejected")
    if critical_fail and fail_on_critical and mode == "apply":
        raise RuntimeError(f"critical DQ breach at {layer}: {critical_fail}")

    return {"layer": layer, "verdict": verdict, "total": total, "failed": rejected}, scorecard
