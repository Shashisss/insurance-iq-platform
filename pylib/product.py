# Databricks notebook source
# MAGIC %md
# MAGIC # pylib Â· product
# MAGIC Generic Gold product builder. Reads the registry (`ctl_gold_product` + `ctl_column_mapping`)
# MAGIC and builds the target table. **No product-specific logic lives here** â everything comes from
# MAGIC an allowlisted vocabulary, so metadata can never smuggle arbitrary SQL.

import sys
_P = "/Workspace/src/pipeline/pylib"
if _P not in sys.path:
    sys.path.insert(0, _P)
import lib as _lib  # noqa: F401
globals().update({k: v for k, v in vars(_lib).items() if not k.startswith("_")})

from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# allowlisted vocabularies â the only expressions metadata may reference
# ---------------------------------------------------------------------------

POSTED_TYPES = ("WRITTEN PREMIUM", "PAYMENT", "CHARGE", "POSTED")
REFUND_TYPES = ("REFUND", "RETURN", "REVERSAL")
EARNED_TYPES = ("EARNED PREMIUM",)


def _sum_posted():
    return F.sum(F.when(F.upper(F.col("transaction_type")).isin(*POSTED_TYPES),
                        F.col("amount")).otherwise(F.lit(0))).cast("decimal(18,2)")


def _sum_abs_refund():
    return F.sum(F.when(F.upper(F.col("transaction_type")).isin(*REFUND_TYPES),
                        F.abs(F.col("amount"))).otherwise(F.lit(0))).cast("decimal(18,2)")


def _sum_earned():
    return F.sum(F.when(F.upper(F.col("transaction_type")).isin(*EARNED_TYPES),
                        F.col("amount")).otherwise(F.lit(0))).cast("decimal(18,2)")


AGGREGATES = {
    "SUM_EARNED_AMOUNT": _sum_earned,
    "SUM_POSTED_AMOUNT": _sum_posted,
    "SUM_ABS_REFUND": _sum_abs_refund,
    "COUNT_DISTINCT_TXN": lambda: F.countDistinct("premium_transaction_id"),
    "MAX_TXN_DATE": lambda: F.max("transaction_date"),
}

CASTS = {
    "MONTH_START": lambda c: F.date_trunc("MONTH", F.col(c)).cast("date"),
    "UPPER_CURRENCY": lambda c: F.upper(F.coalesce(F.trim(F.col(c)), F.lit("USD"))),
}

DERIVED = {
    "NET_WRITTEN": lambda df: (F.coalesce(F.col("written_premium_transaction_amount"), F.lit(0))
                               - F.coalesce(F.col("refund_amount"), F.lit(0))).cast("decimal(18,2)"),
}

SYSTEM = {
    "RECORD_HASH": lambda cols: F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit(""))
                                                            for c in cols]), 256),
    "RUN_ID": None,
    "CREATED_TS": None,
    "UPDATED_TS": None,
}


def load_product(product_id):
    """Registry -> a validated build spec."""
    prod = (spark.table(f"{CTL}.ctl_gold_product")
                 .filter((F.col("product_id") == product_id) & F.col("active_flag"))
                 .limit(2).collect())
    if len(prod) != 1:
        raise ValueError(f"expected one active product_id={product_id!r}, found {len(prod)}")
    p = prod[0].asDict()

    cols = (spark.table(f"{CTL}.ctl_column_mapping")
                 .filter((F.col("product_id") == product_id) & F.col("active_flag"))
                 .orderBy("execution_order").collect())
    if not cols:
        raise ValueError(f"no active column mapping for product {product_id!r}")

    spec = {"product": p, "columns": [c.asDict() for c in cols]}
    for c in spec["columns"]:
        mt = (c["transformation_type"] or "").upper()
        expr = (c["aggregation_rule"] or "")
        if mt == "AGGREGATE" and expr not in AGGREGATES:
            raise ValueError(f"{c['target_column']}: unknown aggregate {expr!r}")
        if mt == "CAST" and expr not in CASTS:
            raise ValueError(f"{c['target_column']}: unknown cast {expr!r}")
        if mt == "DERIVED" and expr not in DERIVED:
            raise ValueError(f"{c['target_column']}: unknown derivation {expr!r}")
        if mt == "SYSTEM" and expr not in SYSTEM:
            raise ValueError(f"{c['target_column']}: unknown system column {expr!r}")
        if mt not in ("DIRECT", "CAST", "AGGREGATE", "DERIVED", "LOOKUP", "SYSTEM", "PLACEHOLDER"):
            raise ValueError(f"{c['target_column']}: unsupported mapping type {mt!r}")
    return spec


def build_frame(spec, run_id):
    p = spec["product"]
    cols = spec["columns"]
    grain = list(p["grain_columns"])

    base = spark.table(p["base_table"])

    # 1. casts that feed the grain or aggregates
    for c in cols:
        if (c["transformation_type"] or "").upper() == "CAST":
            base = base.withColumn(c["target_column"],
                                   CASTS[c["aggregation_rule"]](c["source_column"] or c["target_column"]))

    # 2. aggregate to grain
    aggs = [AGGREGATES[c["aggregation_rule"]]().alias(c["target_column"])
            for c in cols if (c["transformation_type"] or "").upper() == "AGGREGATE"]
    agg_df = base.groupBy(*grain).agg(*aggs)

    # 3. lookups
    lookups = [c for c in cols if (c["transformation_type"] or "").upper() == "LOOKUP"]
    if lookups:
        tables = sorted({c["source_column"].split(".")[0] for c in lookups})
        if len(tables) != 1:
            raise ValueError(f"lookups must share one table, got {tables}")
        lk = spark.table(f"{BRZ}.{tables[0]}").select(
            F.col("policy_id"),
            *[F.col(c["source_column"].split(".")[1]).alias(c["target_column"]) for c in lookups])
        lk = lk.dropDuplicates(["policy_id"])
        agg_df = agg_df.join(lk, "policy_id", "left")

    # 4. derived / system / placeholder
    df = agg_df
    for c in cols:
        mt = (c["transformation_type"] or "").upper()
        tgt = c["target_column"]
        if mt == "DERIVED":
            df = df.withColumn(tgt, DERIVED[c["aggregation_rule"]](df))
        elif mt == "SYSTEM":
            kind = c["aggregation_rule"]
            if kind == "RECORD_HASH":
                df = df.withColumn(tgt, SYSTEM["RECORD_HASH"](p["hash_columns"]))
            elif kind == "RUN_ID":
                df = df.withColumn(tgt, F.lit(run_id))
            else:
                df = df.withColumn(tgt, F.current_timestamp())
        elif mt == "PLACEHOLDER":
            df = df.withColumn(tgt, F.lit(None).cast(c["target_datatype"]))

    # 5. final shape, in declared order
    return df.select(*[F.col(c["target_column"]) for c in cols])


def validate_grain(df, spec):
    grain = list(spec["product"]["grain_columns"])
    total = df.count()
    keys = df.select(*grain).distinct().count()
    if total != keys:
        raise ValueError(f"grain broken: {total} rows for {keys} distinct {grain}")
    return total


def publish(df, spec, mode="apply"):
    target = spec["product"]["target_table"]
    if mode != "apply":
        return target
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .partitionBy(spec["product"]["partition_column"]).saveAsTable(target))
    return target
