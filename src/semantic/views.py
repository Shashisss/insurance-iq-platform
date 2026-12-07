"""Metric-view publication.

The only supported route from a measure to a consumer-facing view.

A view is built from `ctl_semantic_measure` rows where `approval_status = 'APPROVED'`.
Anything else â DRAFT, REJECTED, REVOKED â stays in metadata and never appears here.
"""
import re

from pyspark.sql import functions as F

VIEW_FOR = {"POL": "policy_metrics", "CLM": "claim_metrics",
            "CST": "customer_metrics", "FIN": "finance_metrics",
            "RNW": "renewal_metrics"}
SOURCE_FOR = {"POL": "policy_360", "CLM": "claim_360",
              "CST": "customer_360", "FIN": "finance_360",
              "RNW": "motor_renewals_2026_360"}

PUBLISHED_STATES = ("APPROVED",)


def _yaml_expr(e):
    return '"' + e.replace('"', '\\"') + '"' if any(ch in e for ch in ("'", ",", ":", "#")) else e


def build(spark, domain):
    """Return (ddl, columns, measure_names) for one domain, approved measures only."""
    ent = (spark.table("insurance.semantic.ctl_semantic_entity")
                .filter(F.col("domain_id") == domain).collect())
    if len(ent) != 1:
        raise ValueError(f"expected one entity for {domain}")
    ent = ent[0]
    source = f"{ent['physical_catalog']}.{ent['physical_schema']}.{ent['physical_table']}"

    dims = (spark.table("insurance.semantic.ctl_semantic_dimension")
                 .filter(F.col("entity_id") == ent["entity_id"])
                 .orderBy("dimension_id")
                 .select("dimension_name", "physical_column").collect())

    ms = (spark.table("insurance.semantic.ctl_semantic_measure")
              .filter((F.col("domain_id") == domain) & F.col("approval_status").isin(list(PUBLISHED_STATES)))
              .orderBy("measure_id")
              .select("measure_name", "sql_expression").collect())

    d = [(r["dimension_name"], r["physical_column"]) for r in dims]

    # a measure whose expression no longer resolves is suspended, not published â and not allowed
    # to break the whole view
    m, suspended = [], []
    for r in ms:
        try:
            spark.sql(f"SELECT {r['sql_expression']} AS v FROM {source} LIMIT 1").collect()
            m.append((r["measure_name"], r["sql_expression"]))
        except Exception:
            suspended.append(r["measure_name"])

    cols = [n for n, _ in d] + [n for n, _ in m]
    head = [f"CREATE OR REPLACE VIEW insurance.semantic.{VIEW_FOR[domain]} ("]
    head += [f"  {c}," for c in cols[:-1]] + [f"  {cols[-1]})"]
    head += ["WITH METRICS", "LANGUAGE YAML", "AS", "$$"]
    dim_block = "\n\n".join(f"  - name: {n}\n    expr: {_yaml_expr(e)}" for n, e in d)
    meas_block = "\n\n".join(f"  - name: {n}\n    expr: {_yaml_expr(e)}" for n, e in m)
    body = (f"version: 1.1\n\nsource: {source}\n\ndimensions:\n{dim_block}\n\n"
            f"measures:\n{meas_block}")
    ddl = "\n".join(head + [body, "$$"])
    # probes over the real expressions catch a bad definition without touching the live view
    probes = []
    if d:
        probes.append(f"SELECT {', '.join([e for _, e in d])} FROM {source} LIMIT 1")
    if m:
        probes.append(f"SELECT {', '.join([e for _, e in m])} FROM {source}")
    return {"ddl": ddl, "cols": cols, "names": [n for n, _ in m],
            "source": source, "probes": probes, "suspended": suspended}


def columns_of(ddl):
    inner = ddl.split("(", 1)[1].split(")", 1)[0]
    return [c.strip().rstrip(",") for c in inner.splitlines() if c.strip()]


def publish(spark, domain, dry_run=False):
    """Validate with a probe, then CREATE OR REPLACE (atomic). Returns a report dict."""
    spec = build(spark, domain)
    view = f"insurance.semantic.{VIEW_FOR[domain]}"

    # guard: the definitions must resolve against the real table.
    # a failure here leaves the published view exactly as it was.
    try:
        for q in spec["probes"]:
            spark.sql(q).collect()
    except Exception as exc:
        raise ValueError(f"{view}: definition does not resolve â {type(exc).__name__}: {str(exc)[:200]}")

    # retire what no longer resolves, and leave a trace
    for name in spec["suspended"]:
        spark.sql(f"""
            UPDATE insurance.semantic.ctl_semantic_measure
               SET approval_status = 'SUSPENDED'
             WHERE domain_id = '{domain}' AND measure_name = '{name}' AND approval_status = 'APPROVED'
        """)
    if spec["suspended"]:
        rows = [(f"IMP_SUS_{name[:20]}_{domain}", "SUSPENDED", domain, name,
                 f"{name} suspended: its expression no longer resolves against {spec['source']}")
                for name in spec["suspended"]]
        (spark.createDataFrame(rows, "impact_id string, event_type string, object_id string, column_name string, recommendation string")
         .write.mode("append").saveAsTable("insurance.control.ctl_semantic_impact"))

    report = {"domain": domain, "view": view, "measures": len(spec["names"]),
              "columns": len(spec["cols"]), "published": spec["names"],
              "suspended": spec["suspended"], "dry_run": dry_run}
    if not dry_run:
        spark.sql(spec["ddl"])
        n = len(spark.table(view).columns)
        report["verified_columns"] = n
        if n != len(spec["cols"]):
            raise ValueError(f"{view}: built with {n} columns, expected {len(spec['cols'])}")
    return report
