# Databricks notebook source
# MAGIC %md
# MAGIC # infer relationships
# MAGIC Looks for joins the ontology does not have yet: two entity tables sharing an `_id` column, where the
# MAGIC target side is unique and the keys actually overlap.
# MAGIC
# MAGIC Proposes only. Rows land with `approved_flag = false` and the evidence beside them.

# COMMAND ----------

dbutils.widgets.text("mode", "apply")
MODE = dbutils.widgets.get("mode").strip().lower()

import json

from pyspark.sql import functions as F

ents = (spark.table("insurance.semantic.ctl_semantic_entity")
             .select("entity_id", "domain_id", "physical_catalog", "physical_schema",
                     "physical_table", "grain_definition").collect())
existing = {(r["source_entity_id"], r["target_entity_id"], r["source_join_column"])
            for r in spark.table("insurance.semantic.ctl_semantic_relationship").collect()}

print(f"entities: {len(ents)} Â· declared relationships: {len(existing)}")

# COMMAND ----------

def cols_and_counts(e):
    fqn = f"{e['physical_catalog']}.{e['physical_schema']}.{e['physical_table']}"
    df = spark.table(fqn)
    return fqn, [c for c in df.columns if c.lower().endswith("_id")], df.count()


catalog = []
for e in ents:
    fqn, id_cols, n = cols_and_counts(e)
    catalog.append({"entity": e, "fqn": fqn, "ids": id_cols, "rows": n})

proposals = []
for src in catalog:
    for tgt in catalog:
        if src["entity"]["entity_id"] == tgt["entity"]["entity_id"]:
            continue
        for col in set(src["ids"]) & set(tgt["ids"]):
            if (src["entity"]["entity_id"], tgt["entity"]["entity_id"], col) in existing:
                continue
            # target must be unique on the key (many-to-one), and the keys must actually meet
            tdf = spark.table(tgt["fqn"]).select(col).filter(F.col(col).isNotNull())
            n_t = tdf.count()
            if n_t == 0:
                continue
            uniq = tdf.distinct().count() / n_t
            sdf = spark.table(src["fqn"]).select(col).filter(F.col(col).isNotNull())
            overlap = spark.sql(f"""
                SELECT COUNT(*) FROM (SELECT DISTINCT `{col}` FROM {src['fqn']} WHERE `{col}` IS NOT NULL) s
                WHERE s.`{col}` IN (SELECT `{col}` FROM {tgt['fqn']})
            """).collect()[0][0]
            n_s = sdf.distinct().count()
            cover = overlap / n_s if n_s else 0
            if uniq > 0.99 and cover > 0.5:
                proposals.append({
                    "src": src["entity"]["entity_id"], "tgt": tgt["entity"]["entity_id"],
                    "col": col, "uniq": round(uniq, 3), "cover": round(cover, 3)})

# keep the strongest proposal per (source â target)
best = {}
for p in proposals:
    k = (p["src"], p["tgt"])
    if k not in best or p["cover"] > best[k]["cover"]:
        best[k] = p

print(f"proposals: {len(best)}")
for p in best.values():
    print(f"  {p['src']} -> {p['tgt']} on {p['col']}  unique={p['uniq']} cover={p['cover']}")

# COMMAND ----------

if MODE == "apply" and best:
    spark.sql("""
        CREATE TABLE IF NOT EXISTS insurance.semantic.ctl_relationship_evidence (
          relationship_id STRING, source_entity_id STRING, target_entity_id STRING,
          join_column STRING, target_uniqueness DOUBLE, key_coverage DOUBLE, proposed_at TIMESTAMP
        ) USING DELTA
    """)
    rows = []
    for i, p in enumerate(best.values(), 1):
        rid_ = f"REL_{p['src'].replace('ENT_','')}_{p['tgt'].replace('ENT_','')}"[:40]
        rows.append((rid_, p["src"], p["tgt"], p["col"], p["uniq"], p["cover"]))
        spark.sql(f"""
            MERGE INTO insurance.semantic.ctl_semantic_relationship t
            USING (SELECT '{rid_}' id) s ON t.relationship_id = s.id
            WHEN NOT MATCHED THEN INSERT
              (relationship_id, source_entity_id, target_entity_id, source_join_column,
               target_join_column, relationship_type, cardinality, join_type, approved_flag)
              VALUES ('{rid_}', '{p['src']}', '{p['tgt']}', '{p['col']}', '{p['col']}',
                      'MANY_TO_ONE', 'many-to-one', 'INNER', false)
        """)
    (spark.createDataFrame(rows,
        "relationship_id string, source_entity_id string, target_entity_id string, join_column string, "
        "target_uniqueness double, key_coverage double")
     .withColumn("proposed_at", F.current_timestamp())
     .write.mode("append").saveAsTable("insurance.semantic.ctl_relationship_evidence"))
    print(f"written as unapproved relationships: {len(rows)}")

# COMMAND ----------

display(spark.sql("""SELECT relationship_id, source_entity_id, target_entity_id, source_join_column, approved_flag
                     FROM insurance.semantic.ctl_semantic_relationship ORDER BY approved_flag, relationship_id"""))
dbutils.notebook.exit(json.dumps({"proposed": len(best)}))
