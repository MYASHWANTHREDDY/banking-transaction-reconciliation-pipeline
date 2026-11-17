# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingest
# MAGIC Loads landing files not yet in processed_files into the Bronze tables,
# MAGIC tagged with the job run id.

# COMMAND ----------

dbutils.widgets.text("run_date", "")
dbutils.widgets.text("run_id", "")
dbutils.widgets.dropdown("env", "databricks", ["databricks", "local"])

# COMMAND ----------

import json
import os
import sys
from datetime import date

os.environ["PIPELINE_ENV"] = dbutils.widgets.get("env")
sys.path.append(os.path.abspath(".."))

from config import config
from src.run_pipeline import run_stage
from src.spark_session import ensure_schema

run_date_arg = dbutils.widgets.get("run_date")
run_date = date.fromisoformat(run_date_arg) if run_date_arg else date.today()
run_id = dbutils.widgets.get("run_id")
if not run_id:
    raise ValueError("run_id is required so every task in the job works on the same batch")

# COMMAND ----------

ensure_schema(spark)
result = run_stage(spark, run_id, "bronze_ingest", run_date, config.LANDING_PATH)
dbutils.notebook.exit(json.dumps(result, default=str))
