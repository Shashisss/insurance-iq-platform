# Databricks notebook source
# MAGIC %md
# MAGIC # review card
# MAGIC One notebook the business owner runs. It shows what is waiting, and one approval does both jobs:
# MAGIC the column is added to the Gold product **and** any measure drafted from it is approved in the same step.
# MAGIC
# MAGIC | mode | what it does |
# MAGIC |---|---|
# MAGIC | `list` | the cards: pending Gold columns with their owner, and pending measures |
# MAGIC | `approve` | approve the column â rebuild the product â approve its drafted measure â republish the view |
# MAGIC | `reject` | record the refusal with a reason; nothing is added, nothing is published |
# MAGIC
# MAGIC Nothing happens without a reviewer name â that is the accountability record.

# COMMAND ----------

import sys
if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")

dbutils.widgets.text("mode", "list")               # list | approve | reject
dbutils.widgets.text("product", "policy_360")
dbutils.widgets.text("column", "min_deductible")
dbutils.widgets.text("reviewer", "")
dbutils.widgets.text("comment", "")

MODE = dbutils.widgets.get("mode").strip().lower()
PRODUCT = dbutils.widgets.get("product").strip()
COLUMN = dbutils.widgets.get("column").strip()
REVIEWER = dbutils.widgets.get("reviewer").strip()
COMMENT = dbutils.widgets.get("comment").strip()

import json
import uuid

from pyspark.sql import functions as F
from semantic import views

PRODUCT_NB = {"policy_360": "/src/pipeline/notebooks/06b_policy_360"}

# COMMAND ----------

# MAGIC %md
# MAGIC ### the cards

# COMMAND ----------

cards = spark.sql(f"""
    SELECT g.product_id, g.column_name, g.expression, g.data_type, g.note, g.status,
           o.business_owner AS approver, o.business_domain AS domain, o.sla_minutes
    FROM insurance.control.ctl_gold_column g
    LEFT JOIN insurance.governance.ctl_data_owner o ON o.data_product_id = g.product_id
    WHERE g.status = 'PENDING'
    ORDER BY g.product_id, g.column_name
""")

measures = spark.sql("""
    SELECT m.domain_id, m.measure_name, m.sql_expression, m.approval_status, m.owner
    FROM insurance.semantic.ctl_semantic_measure m
    WHERE m.approval_status = 'DRAFT'
    ORDER BY m.domain_id, m.measure_name
""")

if MODE == "list":
    print("Pending Gold changes")
    display(cards)
    print("Pending measures")
    display(measures)
    n = cards.count() + measures.count()
    print(f"{n} decision(s) waiting")
    dbutils.notebook.exit(json.dumps({"cards": cards.count(), "measures": measures.count()}))

# COMMAND ----------

# MAGIC %md
# MAGIC ### decide

# COMMAND ----------

assert REVIEWER, "a reviewer is required â the approval needs a name on it"
assert PRODUCT in PRODUCT_NB, f"no product notebook registered for {PRODUCT}"

row = (spark.table("insurance.control.ctl_gold_column")
            .filter((F.col("product_id") == PRODUCT) & (F.col("column_name") == COLUMN)).collect())
if not row:
    raise ValueError(f"no card for {PRODUCT}.{COLUMN}")
row = row[0]
if row["status"] != "PENDING":
    raise ValueError(f"{PRODUCT}.{COLUMN} is already {row['status']}")

decision = "APPROVED" if MODE == "approve" else "REJECTED"
print(f"{MODE}: {PRODUCT}.{COLUMN} ({row['expression']}) -> {decision}")

spark.sql(f"""
    UPDATE insurance.control.ctl_gold_column
       SET status = '{decision}', decided_by = '{REVIEWER}', decided_at = current_timestamp()
     WHERE product_id = '{PRODUCT}' AND column_name = '{COLUMN}'
""")

result = {"decision": decision, "product": PRODUCT, "column": COLUMN,
          "gold_rebuilt": False, "measures_approved": [], "view": None}

# COMMAND ----------

if MODE == "approve":
    # 1 Â· rebuild the product so the column actually exists in Gold
    try:
        dbutils.notebook.run(PRODUCT_NB, 900, {"mode": "apply", "pipeline_run_id": f"CARD_{uuid.uuid4().hex[:8].upper()}"})
        spark.catalog.refreshTable(f"insurance.gold.{PRODUCT}")   # the child wrote; drop the cached schema
        cols = [c.lower() for c in spark.table(f"insurance.gold.{PRODUCT}").columns]
        result["gold_rebuilt"] = COLUMN.lower() in cols
        print(f"gold.{PRODUCT}: {'has' if result['gold_rebuilt'] else 'MISSING'} {COLUMN}")
    except Exception as exc:
        print(f"product rebuild failed: {type(exc).__name__}: {str(exc)[:200]} â approval kept, run the pipeline")

    # 2 Â· the same approval covers any measure drafted from this column
    drafts = (spark.table("insurance.semantic.ctl_semantic_measure")
                   .filter((F.col("approval_status") == "DRAFT") &
                           F.lower(F.col("sql_expression")).contains(COLUMN.lower()))
                   .select("measure_id", "measure_name", "domain_id").collect())
    for d in drafts:
        spark.sql(f"""
            UPDATE insurance.semantic.ctl_semantic_measure
               SET approval_status = 'APPROVED', approved_by = '{REVIEWER}', approved_at = current_timestamp()
             WHERE measure_id = '{d['measure_id']}'
        """)
        spark.sql(f"""
            INSERT INTO insurance.semantic.ctl_measure_approval
            (decision_id, measure_id, measure_name, domain_id, action, from_state, to_state, reviewer, comment, decided_at)
            VALUES ('DEC_{uuid.uuid4().hex[:8].upper()}', '{d['measure_id']}', '{d['measure_name']}',
                    '{d['domain_id']}', 'approve', 'DRAFT', 'APPROVED', '{REVIEWER}',
                    'approved with the gold change for {COLUMN}', current_timestamp())
        """)
        result["measures_approved"].append(d["measure_name"])
    if drafts:
        print(f"measures approved with the same card: {result['measures_approved']}")

    # 3 Â· publish only what is approved
    domain = {"policy_360": "POL", "claim_360": "CLM",
              "customer_360": "CST", "finance_360": "FIN"}[PRODUCT]
    try:
        rep = views.publish(spark, domain)
        result["view"] = rep["view"]
        print(f"published {rep['view']}: {rep['measures']} measures Â· {rep['verified_columns']} columns")
    except Exception as exc:
        print(f"publish failed: {type(exc).__name__}: {str(exc)[:200]} â previous view kept")

# COMMAND ----------

display(spark.sql(f"""
    SELECT product_id, column_name, status, decided_by, decided_at
    FROM insurance.control.ctl_gold_column ORDER BY product_id, column_name
"""))
dbutils.notebook.exit(json.dumps(result))
