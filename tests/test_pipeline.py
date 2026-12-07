# Databricks notebook source
# MAGIC %md
# MAGIC # tests ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ· pipeline contract
# MAGIC Assertions over the data the pipeline produces. Fails loudly if a number moves.
# MAGIC Run: attach compute, Run all. Every row must say PASS.

# COMMAND ----------

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")
from common.config import CATALOG, CTL, AUD, GLD, SLV, BRZ

checks = []


def check(name, actual, expected):
    ok = actual == expected
    checks.append((name, str(actual), str(expected), "PASS" if ok else "FAIL"))


def count(fqn):
    return spark.table(fqn).count()

# COMMAND ----------

# grain and volume
check("bronze.claim rows", count(f"{BRZ}.claim"), 1000)
check("silver.claim rows", count(f"{SLV}.claim"), 1000)
check("policy_360 rows", count(f"{GLD}.policy_360"), 800)
check("customer_360 rows", count(f"{GLD}.customer_360"), 500)
check("claim_360 rows", count(f"{GLD}.claim_360"), 1000)

# grain integrity
for t, k in [("policy_360", "policy_id"), ("customer_360", "customer_id"), ("claim_360", "claim_id")]:
    fq = f"{GLD}.{t}"
    check(f"{t} grain", count(fq), spark.table(fq).select(k).distinct().count())

# reconciliation across products
p = spark.table(f"{GLD}.policy_360").agg({"premium_amount": "sum"}).collect()[0][0]
c = spark.table(f"{GLD}.customer_360").agg({"premium_total": "sum"}).collect()[0][0]
check("premium reconciles policy vs customer", round(p, 2), round(c, 2))

# semantic + governance
check("semantic domains", count("insurance.semantic.ctl_semantic_domain"), 4)
check("semantic measures (floor 28)", count("insurance.semantic.ctl_semantic_measure") >= 28, True)
check("metric views", spark.sql("SELECT COUNT(*) c FROM insurance.information_schema.tables WHERE table_schema='semantic' AND table_type='METRIC_VIEW'").collect()[0]["c"], 4)
check("genie spaces registered", count("insurance.semantic.ctl_genie_agent_config"), 4)
check("genie trusted assets", count("insurance.semantic.ctl_genie_trusted_asset"), 8)
check("pii classified (floor 4)", spark.sql("SELECT COUNT(*) c FROM insurance.governance.ctl_data_classification WHERE contains_pii").collect()[0]["c"] >= 4, True)
check("every pii column has a mask", spark.sql("""SELECT COUNT(*) c FROM insurance.governance.ctl_data_classification
      WHERE contains_pii AND (masking_policy IS NULL OR masking_policy = '')""").collect()[0]["c"], 0)

# audit closed
# ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ the ontology ÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
check("relationships declared", spark.sql("""SELECT COUNT(*) FROM insurance.semantic.ctl_semantic_relationship
      WHERE approved_flag""").collect()[0][0], 4)
check("no orphan relationships", spark.sql("""
      SELECT COUNT(*) FROM insurance.semantic.ctl_semantic_relationship r
      WHERE NOT EXISTS (SELECT 1 FROM insurance.semantic.ctl_semantic_entity e WHERE e.entity_id = r.source_entity_id)
         OR NOT EXISTS (SELECT 1 FROM insurance.semantic.ctl_semantic_entity e WHERE e.entity_id = r.target_entity_id)
      """).collect()[0][0], 0)
check("join columns exist in gold", spark.sql("""
      WITH cols AS (SELECT lower(table_schema||'.'||table_name) AS tbl, lower(column_name) AS col
                    FROM insurance.information_schema.columns WHERE table_schema='gold')
      SELECT COUNT(*) FROM insurance.semantic.ctl_semantic_relationship r
      JOIN insurance.semantic.ctl_semantic_entity src ON src.entity_id = r.source_entity_id
      JOIN insurance.semantic.ctl_semantic_entity tgt ON tgt.entity_id = r.target_entity_id
      WHERE NOT EXISTS (SELECT 1 FROM cols WHERE cols.tbl=lower(src.physical_schema||'.'||src.physical_table)
                          AND cols.col=lower(r.source_join_column))
         OR NOT EXISTS (SELECT 1 FROM cols WHERE cols.tbl=lower(tgt.physical_schema||'.'||tgt.physical_table)
                          AND cols.col=lower(r.target_join_column))
      """).collect()[0][0], 0)
check("glossary terms approved", spark.sql("""SELECT COUNT(*) FROM insurance.governance.ctl_business_glossary
      WHERE approval_status='APPROVED'""").collect()[0][0] >= 10, True)
check("every term is defined", spark.sql("""SELECT COUNT(*) FROM insurance.governance.ctl_business_glossary
      WHERE length(business_definition) > 20""").collect()[0][0], 12)
check("dimensions carry a hierarchy", spark.sql("""SELECT COUNT(*) FROM insurance.semantic.ctl_semantic_dimension
      WHERE hierarchy_name IS NOT NULL AND hierarchy_name <> ''""").collect()[0][0] >= 8, True)
check("ontology view answers", spark.sql("SELECT COUNT(*) FROM insurance.semantic.v_ontology").collect()[0][0] >= 40, True)

last = spark.sql(f"SELECT status FROM {AUD}.audit_pipeline_run ORDER BY started_at DESC LIMIT 1").collect()[0]["status"]
check("last run closed", last in ("SUCCESS", "FAILED"), True)

# COMMAND ----------

display(spark.createDataFrame(checks, "check string, actual string, expected string, verdict string"))
failed = [c for c in checks if c[3] == "FAIL"]
print(f"{len(checks) - len(failed)}/{len(checks)} passed")
assert not failed, f"failed: {[c[0] for c in failed]}"# Ã¢ÂÂÃ¢ÂÂ publication gate: only approved measures are consumer-visible Ã¢ÂÂÃ¢ÂÂÃ¢ÂÂÃ¢ÂÂÃ¢ÂÂÃ¢ÂÂÃ¢ÂÂÃ¢ÂÂÃ¢ÂÂÃ¢ÂÂ
check("no unapproved measure in a view", spark.sql("""
      SELECT COUNT(*) FROM insurance.information_schema.columns c
      JOIN insurance.semantic.ctl_semantic_measure m ON lower(c.column_name) = lower(m.measure_name)
      WHERE c.table_schema = 'semantic'
        AND c.table_name IN ('policy_metrics','claim_metrics','customer_metrics','finance_metrics')
        AND m.approval_status <> 'APPROVED'
      """).collect()[0][0], 0)
check("every approved measure is published", spark.sql("""
      SELECT COUNT(*) FROM insurance.semantic.ctl_semantic_measure m
      WHERE m.approval_status = 'APPROVED'
        AND NOT EXISTS (SELECT 1 FROM insurance.information_schema.columns c
                        WHERE c.table_schema='semantic' AND lower(c.column_name) = lower(m.measure_name)
                          AND c.table_name IN ('policy_metrics','claim_metrics','customer_metrics','finance_metrics'))
      """).collect()[0][0], 0)
check("approval decisions are audited", spark.sql("""
      SELECT COUNT(*) FROM insurance.semantic.ctl_measure_approval WHERE reviewer IS NOT NULL
      """).collect()[0][0] >= 1, True)

check("approved gold columns exist", spark.sql("""
      SELECT COUNT(*) FROM insurance.control.ctl_gold_column g
      WHERE g.status = 'APPROVED'
        AND NOT EXISTS (SELECT 1 FROM insurance.information_schema.columns c
                        WHERE c.table_schema = 'gold' AND c.table_name = g.product_id
                          AND lower(c.column_name) = lower(g.column_name))
      """).collect()[0][0], 0)


