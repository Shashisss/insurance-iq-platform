# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # lane B Â· demo panel
# MAGIC Four boxes, one Run. Change a box, run it again â each run is a new attempt, the old ones stay
# MAGIC in `control.ctl_lane_b_session`.
# MAGIC
# MAGIC | box | what it does |
# MAGIC |---|---|
# MAGIC | `file` | the file to land â prefilled, edit on demand |
# MAGIC | `question` | what you want to know â prefilled |
# MAGIC | `approve` | `yes` approves and publishes; `no` shows the gate holding; `-` switches to turn-by-turn using `message` |
# MAGIC | `session_id` | groups the attempts in the audit table |
# MAGIC
# MAGIC The code is not here. It is `src/lane_b/engine.py` â this notebook is only the input surface.

# COMMAND ----------

import sys

if "/Workspace/src/pipeline/src" not in sys.path:
    sys.path.insert(0, "/Workspace/src/pipeline/src")

dbutils.widgets.text("file", "/Volumes/insurance/bronze/landing/motor_renewals_2026.csv")
dbutils.widgets.text("question", "Why are customers not renewing?")
dbutils.widgets.text("approve", "yes")
dbutils.widgets.text("session_id", "demo")
dbutils.widgets.text("message", "-")

# COMMAND ----------

from pyspark.sql import functions as F

from lane_b.engine import run_once, run_turn

FILE = dbutils.widgets.get("file").strip()
QUESTION = dbutils.widgets.get("question").strip()
APPROVE = dbutils.widgets.get("approve").strip() or "yes"
SESSION = dbutils.widgets.get("session_id").strip() or "demo"
MESSAGE = dbutils.widgets.get("message").strip()

if APPROVE == "-":
    convo, rows = run_turn(spark, dbutils, MESSAGE, SESSION)
else:
    convo, rows = run_once(spark, dbutils, FILE, QUESTION, APPROVE, SESSION)

# COMMAND ----------

for role, text in convo:
    print(("\nð  " if role == "user" else "\nð¤  ") + text)

# COMMAND ----------

if rows:
    display(spark.createDataFrame(
        [(r["slice"], float(r["total"])) for r in rows], "slice string, total double")
        .orderBy("total", ascending=False))

display(spark.table("insurance.control.ctl_lane_b_session")
        .filter(F.col("session_id") == SESSION)
        .orderBy("attempt", "turn", "role"))