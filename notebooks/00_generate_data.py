# Databricks notebook source
# MAGIC %md
# MAGIC # Generate synthetic extracts
# MAGIC One-time setup: writes the synthetic SQL Server style CSV extracts into the landing volume.
# MAGIC Not part of the scheduled job.

# COMMAND ----------

dbutils.widgets.dropdown("env", "databricks", ["databricks", "local"])

# COMMAND ----------

import json
import os
import sys

os.environ["PIPELINE_ENV"] = dbutils.widgets.get("env")
sys.path.append(os.path.abspath(".."))

from config import config
from src.generate_data import generate

# COMMAND ----------

summary = generate(landing_path=config.LANDING_PATH)
dbutils.notebook.exit(json.dumps(summary, default=str))
