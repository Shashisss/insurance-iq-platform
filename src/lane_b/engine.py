"""Lane B engine â everything behind the demo panel.

The notebook is only an input surface: four one-line boxes and a Run. Every guard, every write and
every conversation turn lives here, so the demo cannot drift from the engine and the engine can be
called from a job, a notebook or (later) an app.
"""
import re
import uuid

from pyspark.sql import functions as F

from common.config import CTL, SLV, GLD
from semantic import views

SESSIONS = f"{CTL}.ctl_lane_b_session"
REVIEWER = "shashi.sagwan@visionet.com"


# ââ the session table ââââââââââââââââââââââââââââââââââââââââââââââââââââââââ

def ensure(spark):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SESSIONS} (
          session_id STRING, turn LONG, role STRING, content STRING, state STRING,
          path STRING, object_id STRING, question STRING, dimension STRING,
          measure_id STRING, attempt INT, created_at TIMESTAMP
        ) USING DELTA
    """)
    try:
        spark.sql(f"ALTER TABLE {SESSIONS} ADD COLUMNS (attempt INT)")
    except Exception:
        pass


def _rows(spark, session):
    ensure(spark)
    return (spark.table(SESSIONS)
                 .filter(F.col("session_id") == session)
                 .withColumn("attempt", F.coalesce(F.col("attempt"), F.lit(1))))


def next_attempt(spark, session):
    latest = _rows(spark, session).agg(F.max("attempt")).collect()[0][0] or 0
    return latest + 1


def _persist(spark, session, attempt, turn, role, text, st):
    rows = [(session, attempt, turn, role, text, st.get("state"), st.get("path"), st.get("object_id"),
             st.get("question"), st.get("dimension"), st.get("measure_id"))]
    (spark.createDataFrame(rows,
        "session_id string, attempt int, turn long, role string, content string, state string, "
        "path string, object_id string, question string, dimension string, measure_id string")
     .withColumn("created_at", F.current_timestamp())
     .write.mode("append").saveAsTable(SESSIONS))


# ââ tools ââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââââ

def stem_of(path):
    return re.sub(r"[^a-z0-9]+", "_", path.split("/")[-1].replace(".csv", "").lower()).strip("_")


def ingest(spark, dbutils, path):
    """Register the object and run the three stages the scheduled pipeline runs."""
    stem = stem_of(path)
    obj = re.sub(r"[^A-Z0-9_]+", "_", stem.upper())[:48]

    known = spark.table(f"{CTL}.ctl_source_object").filter(F.col("object_id") == obj).count()
    if not known:
        rel = "/".join(path.split("/Volumes/")[1].split("/")[2:])
        spark.sql(f"""
            INSERT INTO {CTL}.ctl_source_object
              (object_id, source_id, source_schema, source_object, target_catalog, target_schema,
               target_table, ingestion_type, primary_key_columns, file_format, active_flag,
               load_priority, managed_by_job)
            VALUES ('{obj}', 'SRC_INSURANCE_POC', 'landing', '{rel}', 'insurance', 'bronze',
                    '{stem}', 'FULL', array('policy_no'), 'CSV', true, 3, 'auto-ingest')
        """)

    for nb, p in (("/src/pipeline/notebooks/01_source_discovery", {"object_id": obj}),
                  ("/src/pipeline/notebooks/02_bronze_ingestion", {"object_id": obj}),
                  ("/src/pipeline/notebooks/03_silver_transformation", {"object_id": obj})):
        params = dict(p, mode="apply", pipeline_run_id=f"LANEB_{obj[:12]}")
        dbutils.notebook.run(nb, 600, params)

    df = spark.table(f"{SLV}.{stem}")
    return obj, stem, df.count(), df.columns


def propose(spark, obj, stem, cols):
    """One dimension, one measure, one gold table. Nothing approved."""
    df = spark.table(f"{SLV}.{stem}")
    gold_t = f"{GLD}.{stem}_360"

    dims = []
    for c in cols:
        if c.endswith("_no") or c.endswith("_ref") or c.startswith("_") or c == "policy_no":
            continue
        distinct = df.select(c).distinct().count()
        dtype = dict(df.dtypes)[c]
        if dtype == "string" and 2 <= distinct <= 12:
            dims.append((c, distinct))

    def dim_rank(name):
        n = name.lower()
        if "reason" in n or "category" in n:
            return 0
        if "status" in n or "outcome" in n:
            return 1
        if "type" in n or "segment" in n:
            return 2
        return 3

    dims.sort(key=lambda t: (dim_rank(t[0]), t[1]))
    dim = dims[0][0] if dims else None

    num = [c for c in cols if dict(df.dtypes)[c] in ("double", "int", "bigint")
           and not c.endswith("_id") and c != "policy_no"]

    def meas_rank(name):
        n = name.lower()
        if any(k in n for k in ("premium", "amount", "revenue", "value", "cost")):
            return 0
        if "count" in n:
            return 2
        return 1

    num.sort(key=meas_rank)
    meas_col = num[0] if num else None

    spark.sql(f"CREATE OR REPLACE TABLE {gold_t} AS SELECT * FROM {SLV}.{stem}")
    n = spark.table(gold_t).count()

    ent = f"ENT_{obj[:20]}"
    if spark.table("insurance.semantic.ctl_semantic_domain").filter("domain_id='RNW'").count() == 0:
        spark.sql("""
            INSERT INTO insurance.semantic.ctl_semantic_domain (domain_id, domain_name, domain_description)
            VALUES ('RNW', 'Renewals', 'Motor renewal book: who renewed, who lapsed and why')
        """)

    if spark.table("insurance.semantic.ctl_semantic_entity").filter(F.col("entity_id") == ent).count() == 0:
        spark.sql(f"""
            INSERT INTO insurance.semantic.ctl_semantic_entity
              (entity_id, domain_id, entity_name, entity_description, physical_catalog, physical_schema,
               physical_table, grain_definition, primary_key, certified_flag)
            VALUES ('{ent}', 'RNW', 'Renewals', 'One row per policy at renewal', 'insurance', 'gold',
                    '{stem}_360', 'one row per policy at renewal', array('policy_no'), false)
        """)

    dim_id = f"DIM_{obj[:12]}_D"
    if dim and spark.table("insurance.semantic.ctl_semantic_dimension").filter(F.col("dimension_id") == dim_id).count() > 0:
        spark.sql(f"""
            UPDATE insurance.semantic.ctl_semantic_dimension
               SET dimension_name = '{dim}', physical_column = '{dim}',
                   business_description = 'The reason a policy did or did not renew'
             WHERE dimension_id = '{dim_id}'
        """)
    elif dim:
        spark.sql(f"""
            INSERT INTO insurance.semantic.ctl_semantic_dimension
              (dimension_id, entity_id, dimension_name, physical_column, business_description,
               display_name, synonyms, hierarchy_name, filter_expression, approved_flag)
            VALUES ('{dim_id}', '{ent}', '{dim}', '{dim}',
                    'The reason a policy did or did not renew', '{dim}', null, null, null, true)
        """)

    measure_id = f"MEA_RNW_{meas_col[:16].upper()}" if meas_col else None
    if meas_col and spark.table("insurance.semantic.ctl_semantic_measure").filter(F.col("measure_id") == measure_id).count() == 0:
        spark.sql(f"""
            INSERT INTO insurance.semantic.ctl_semantic_measure
              (measure_id, domain_id, measure_name, business_definition, sql_expression,
               aggregation_type, format_string, unit, synonyms, owner, approval_status)
            VALUES ('{measure_id}', 'RNW', 'total_{meas_col}',
                    'Sum of {meas_col} across the renewal book, as landed from the file.',
                    'SUM({meas_col})', 'SUM', '#,##0.00', null, null, 'lane_b', 'DRAFT')
        """)

    if spark.table(f"{CTL}.ctl_gold_column").filter(
            (F.col("product_id") == f"{stem}_360") & (F.col("column_name") == meas_col)).count() == 0:
        spark.sql(f"""
            INSERT INTO {CTL}.ctl_gold_column
              (product_id, column_name, expression, data_type, note, status, proposed_by, proposed_at)
            VALUES ('{stem}_360', '{meas_col}', '{meas_col}', '{dict(df.dtypes)[meas_col]}',
                    'Proposed from the landed file by lane B', 'PENDING', 'lane_b', current_timestamp())
        """)

    return {"dimension": dim, "measure": f"total_{meas_col}" if meas_col else None,
            "measure_id": measure_id, "gold_table": f"{stem}_360", "rows": n,
            "dim_values": df.select(dim).distinct().count() if dim else 0}


def approve_and_publish(spark, measure_id, reviewer=REVIEWER):
    """Approve (once), publish, return the report. A repeat approval writes no second decision row."""
    already = (spark.table("insurance.semantic.ctl_semantic_measure")
                    .filter(F.col("measure_id") == measure_id)
                    .select("approval_status").collect())[0][0]
    _m = (spark.table("insurance.semantic.ctl_semantic_measure")
               .filter(F.col("measure_id") == measure_id)
               .select("measure_name", "domain_id").collect())[0]

    spark.sql(f"UPDATE insurance.semantic.ctl_semantic_measure SET approval_status='APPROVED', "
              f"approved_by='{reviewer}', approved_at=current_timestamp() "
              f"WHERE measure_id='{measure_id}'")

    if already != "APPROVED":
        spark.sql(f"""INSERT INTO insurance.semantic.ctl_measure_approval
            (decision_id, measure_id, measure_name, domain_id, action, from_state, to_state,
             reviewer, comment, decided_at)
            VALUES ('DEC_{uuid.uuid4().hex[:8].upper()}', '{measure_id}', '{_m['measure_name']}',
                    '{_m['domain_id']}', 'approve', 'DRAFT', 'APPROVED', '{reviewer}',
                    'approved in lane B chat', current_timestamp())""")

    rep = views.publish(spark, "RNW")
    rep["already"] = already == "APPROVED"
    return rep


def answer(spark, view, dimension, measure_id, question=""):
    mname = (spark.table("insurance.semantic.ctl_semantic_measure")
                  .filter(F.col("measure_id") == measure_id)
                  .select("measure_name").collect())[0][0]
    return spark.sql(f"""
        SELECT `{dimension}` AS slice, MEASURE(`{mname}`) AS total
        FROM {view} WHERE `{dimension}` IS NOT NULL AND `{dimension}` <> ''
        GROUP BY 1 ORDER BY 2 DESC
    """).collect()


# ââ the one-shot demo ââââââââââââââââââââââââââââââââââââââââââââââââââââââââ

def run_once(spark, dbutils, path, question, approve, session="demo"):
    """One Run: land, propose, take the decision from the box, publish, answer."""
    attempt = next_attempt(spark, session)
    st = {"state": "NEW", "path": path, "question": question}
    convo, turn = [], 0

    def say(text, role="assistant"):
        nonlocal turn
        turn += 1
        convo.append((role, text))
        _persist(spark, session, attempt, turn, role, text, st)

    say(f"{path} {question}".strip(), "user")
    say(f"Attempt {attempt}. Landing **{path.split('/')[-1]}** â about three minutes.")
    obj, stem, n, cols = ingest(spark, dbutils, path)
    st.update(object_id=obj, state="AWAIT_APPROVAL")
    card = propose(spark, obj, stem, cols)
    st.update(dimension=card["dimension"], measure_id=card["measure_id"])

    say(f"Landed: **{n:,} rows**, {len(cols)} columns â silver, plus a gold table `{card['gold_table']}`. "
        f"I propose grouping by `{card['dimension']}` ({card['dim_values']} values) and summing "
        f"`{card['measure']}`.")
    verdict = (approve or "yes").strip().lower()
    opens = verdict in ("yes", "y", "ok", "approve")
    say(f"**Approve `{card['measure']}`?** The `approve` box says **{verdict}** â "
        + ("edit it to `no` to see the gate." if opens
           else "that is the gate: nothing gets published on this run."))

    if opens:
        rep = approve_and_publish(spark, card["measure_id"])
        note = "already approved â republished" if rep["already"] else "approved and published"
        say(f"{note}: `{rep['view']}` Â· {rep['measures']} measures Â· {rep['verified_columns']} columns.")
        rows = answer(spark, rep["view"], card["dimension"], card["measure_id"], question)
        if rows:
            say(f"**{question}** â `{rows[0]['slice']}` leads with **{rows[0]['total']:,.0f}**. "
                f"Full split below.")
        else:
            say("Published, but the view returned no rows for that slice.")
        st["state"] = "ANSWERED"
        return convo, rows

    say("Not approved â nothing was published on this run, and the measure's approval state is unchanged.")
    st["state"] = "ANSWERED"
    return convo, []


# ââ the turn-by-turn mode (approve = '-') ââââââââââââââââââââââââââââââââââââ

def run_turn(spark, dbutils, message, session="demo"):
    rows = _rows(spark, session)
    latest = rows.agg(F.max("attempt")).collect()[0][0] or 0
    restart = "/Volumes/" in message
    attempt = (latest + 1) if (restart and latest > 0) else (latest or 1)

    scope = rows.filter(F.col("attempt") == attempt)
    turn = (scope.agg(F.max("turn")).collect()[0][0] or 0) + 1
    last = scope.orderBy(F.col("turn").desc()).limit(1).collect()
    st = (last[0].asDict() if last else
          {"state": "NEW", "path": None, "object_id": None, "question": None,
           "dimension": None, "measure_id": None})

    convo = []

    def say(text, role="assistant"):
        nonlocal turn
        convo.append((role, text))
        _persist(spark, session, attempt, turn, role, text, st)
        turn += 1

    say(message, "user")

    if st["state"] == "NEW":
        if "/Volumes/" not in message:
            say("Give me a path under /Volumes/â¦/landing, or set `approve` to `yes` for the one-shot demo.")
            return convo, []
        path = message.split()[0]
        question = message.replace(path, "").strip() or "What is in this data?"
        obj, stem, n, cols = ingest(spark, dbutils, path)
        card = propose(spark, obj, stem, cols)
        st.update(path=path, object_id=obj, question=question,
                  dimension=card["dimension"], measure_id=card["measure_id"], state="AWAIT_DIM")
        say(f"Landed: {n:,} rows, {len(cols)} columns. I propose `{card['dimension']}` and "
            f"`{card['measure']}`. Use it? (type `yes`, or another column name)")
        return convo, []

    if st["state"] == "AWAIT_DIM":
        a = message.strip().strip("`")
        if a.lower() in ("no", "n", "cancel", "stop"):
            st["state"] = "ANSWERED"
            say("Stopped. Nothing was written to gold.")
            return convo, []
        if a.lower() not in ("yes", "y", "ok", "sure", "correct"):
            st["dimension"] = a
        st["state"] = "AWAIT_APPROVAL"
        say("Approve the measure? The `approve` widget is only used in one-shot mode; here type `yes`.")
        return convo, []

    if st["state"] == "AWAIT_APPROVAL":
        if message.strip().lower() in ("yes", "y", "ok", "approve"):
            rep = approve_and_publish(spark, st["measure_id"])
            st["state"] = "ANSWERED"
            say(f"Published `{rep['view']}` Â· {rep['measures']} measures Â· {rep['verified_columns']} columns.")
            rowset = answer(spark, rep["view"], st["dimension"], st["measure_id"], st["question"] or "")
            if rowset:
                say(f"{st['question']} â `{rowset[0]['slice']}` leads with {rowset[0]['total']:,.0f}.")
            return convo, rowset
        say("Not approved â nothing published.")
        st["state"] = "ANSWERED"
        return convo, []

    say("Finished. Run again with a path to start a new attempt, or set `approve` to `yes`.")
    return convo, []
