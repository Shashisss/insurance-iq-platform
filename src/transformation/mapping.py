"""Silver mapping engine.

Turns ctl_column_mapping rows into a select over the bronze frame â and refuses to
do it quietly when the source no longer matches the metadata.

The three things this module guarantees:

  * a mapped column that is absent from the source stops the stage, by name,
    before anything is written;
  * a source column with no mapping is reported, never silently dropped;
  * a source column whose type no longer matches its declared type is coerced to
    the declared contract with try_cast, and the change is reported.
"""
from pyspark.sql import functions as F

ALLOWED = {"DIRECT", "TRIM", "UPPER", "LOWER", "CAST", "TO_DATE", "CONSTANT"}
TECH = ("_ingestion_timestamp", "_source_system", "_source_object", "_pipeline_run_id")


class SchemaMismatch(ValueError):
    """The source and the mapping metadata disagree. Nothing has been written."""


def _kind(m):
    return (m["transformation_type"] or "DIRECT").upper()


def check(bronze_columns, mappings):
    """Return (missing, unmapped) â no frame is built."""
    cols = set(bronze_columns)
    active = [m for m in mappings if m["active_flag"]]
    missing = [m for m in active
               if _kind(m) != "CONSTANT" and (m["source_column"] or "") not in cols]
    mapped_src = {m["source_column"] for m in active if m["source_column"]}
    unmapped = [c for c in bronze_columns if c not in mapped_src and c not in TECH]
    return missing, unmapped


def build(bronze, mappings, object_id="", strict=True):
    """Apply the active mappings. Returns (frame, report); raises SchemaMismatch."""
    missing, unmapped = check(bronze.columns, mappings)
    if missing and strict:
        detail = ", ".join(f"{m['source_column']} (mapping {m['mapping_id']})" for m in missing)
        raise SchemaMismatch(
            f"source changed for {object_id}: {len(missing)} mapped column(s) are no longer "
            f"present in the source â {detail}. Nothing was written. Fix ctl_column_mapping "
            f"or restore the column, then re-run.")

    dtypes = dict(bronze.dtypes)
    exprs, applied, coerced = [], [], []

    for m in [x for x in mappings if x["active_flag"]]:
        src = m["source_column"]
        tt = _kind(m)
        if tt not in ALLOWED:
            raise SchemaMismatch(
                f"unsupported transformation_type {tt!r} on mapping {m['mapping_id']}")

        if tt == "CONSTANT":
            e = F.lit(m["transformation_expression"])
        else:
            c = F.col(src)
            if tt == "DIRECT":
                declared = (m["source_datatype"] or "").lower()
                actual = (dtypes.get(src) or "").lower()
                if declared and actual and declared != actual:
                    e = c.try_cast(m["target_datatype"])
                    coerced.append({"column": src, "declared": declared,
                                    "actual": actual, "cast_to": m["target_datatype"]})
                else:
                    e = c
            elif tt == "TRIM":
                e = F.trim(c)
            elif tt == "UPPER":
                e = F.upper(c)
            elif tt == "LOWER":
                e = F.lower(c)
            elif tt == "CAST":
                e = c.cast(m["target_datatype"])
            else:  # TO_DATE
                e = F.to_date(c, m["transformation_expression"] or "yyyy-MM-dd")

        exprs.append(e.alias(m["target_column"]))
        applied.append(f"{src}->{m['target_column']}:{tt}")

    tech = [F.col(t) for t in TECH if t in bronze.columns]
    frame = bronze.select(*exprs, *tech)

    return frame, {"applied": len(applied), "mappings": applied,
                   "unmapped": unmapped, "coerced": coerced, "missing": []}


def describe(report):
    """One printable block, so the stage output says what happened to the schema."""
    lines = [f"{report['applied']} mappings applied"]
    if report["unmapped"]:
        lines.append(f"{len(report['unmapped'])} source column(s) have no mapping and were "
                     f"NOT carried: {', '.join(report['unmapped'])}")
    for c in report["coerced"]:
        lines.append(f"type drift: {c['column']} declared {c['declared']} but source is "
                     f"{c['actual']} â coerced with try_cast to {c['cast_to']}")
    return "\n".join(lines)
