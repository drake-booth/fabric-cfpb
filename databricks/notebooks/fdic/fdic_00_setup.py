# Databricks notebook source
# MAGIC %md
# MAGIC # FDIC setup (run once)
# MAGIC Creates the manual override table used by company matching, and checks that the
# MAGIC endpoint config file is where both ADF and the notebooks expect it.
# MAGIC
# MAGIC Bronze/silver/gold FDIC tables are created automatically on first run of the other notebooks.

# COMMAND ----------

dbutils.widgets.text("catalog", "cfpb")
dbutils.widgets.text("landing_root", "/Volumes/cfpb/bronze/landing")
catalog = dbutils.widgets.get("catalog")
landing_root = dbutils.widgets.get("landing_root")

# COMMAND ----------

# Manual overrides win over automatic matching. Use them for the handful of big
# companies the fuzzy match gets wrong or can't find.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.silver.company_institution_override (
  company           STRING  COMMENT 'Company name exactly as it appears in CFPB complaints',
  rssdhcr           BIGINT  COMMENT 'FDIC/Fed holding company RSSD ID (preferred link)',
  cert              BIGINT  COMMENT 'FDIC certificate, if linking to a single bank instead of a holding company',
  institution_type  STRING  COMMENT 'bank, credit_union, credit_bureau_or_reporting, debt_collector, ... ',
  note              STRING,
  updated_at        TIMESTAMP
)
USING DELTA
COMMENT 'Manual company -> institution links. Rows here override automatic matching.'
""")

# COMMAND ----------

import json, os

config_path = f"{landing_root}/_config/fdic_sources.json"
if os.path.exists(config_path):
    cfg = json.load(open(config_path))
    print(f"Found config with {len(cfg)} endpoints:")
    for c in cfg:
        print(f"  {c['endpoint']:<13} {c['frequency']:<9} -> landing/{c['sink_folder']}/run_date=YYYY-MM-DD/")
else:
    print(f"MISSING: {config_path}\nUpload config/fdic_sources.json from the repo to landing/_config/ in ADLS.")
