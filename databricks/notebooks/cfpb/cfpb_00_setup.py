# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # CFPB setup check
# MAGIC Confirms the catalog, schemas and landing volume exist and shows what's already in landing.
# MAGIC Tables are created by the other notebooks on their first run.

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- External locations: tell Unity Catalog it may use these ADLS containers
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS cfpb_landing URL 'abfss://landing@sfab.dfs.core.windows.net/' WITH (STORAGE CREDENTIAL cfpb_cred);
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS cfpb_bronze  URL 'abfss://bronze@sfab.dfs.core.windows.net/'  WITH (STORAGE CREDENTIAL cfpb_cred);
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS cfpb_silver  URL 'abfss://silver@sfab.dfs.core.windows.net/'  WITH (STORAGE CREDENTIAL cfpb_cred);
# MAGIC CREATE EXTERNAL LOCATION IF NOT EXISTS cfpb_gold    URL 'abfss://gold@sfab.dfs.core.windows.net/'    WITH (STORAGE CREDENTIAL cfpb_cred);
# MAGIC
# MAGIC -- Catalog
# MAGIC CREATE CATALOG IF NOT EXISTS cfpb
# MAGIC   MANAGED LOCATION 'abfss://gold@sfab.dfs.core.windows.net/_catalog';
# MAGIC
# MAGIC -- Schemas: tables in each schema are stored in its own container
# MAGIC CREATE SCHEMA IF NOT EXISTS cfpb.bronze MANAGED LOCATION 'abfss://bronze@sfab.dfs.core.windows.net/';
# MAGIC CREATE SCHEMA IF NOT EXISTS cfpb.silver MANAGED LOCATION 'abfss://silver@sfab.dfs.core.windows.net/';
# MAGIC CREATE SCHEMA IF NOT EXISTS cfpb.gold   MANAGED LOCATION 'abfss://gold@sfab.dfs.core.windows.net/';
# MAGIC
# MAGIC -- Volume: makes the landing container readable at /Volumes/cfpb/bronze/landing/
# MAGIC CREATE EXTERNAL VOLUME IF NOT EXISTS cfpb.bronze.landing
# MAGIC   LOCATION 'abfss://landing@sfab.dfs.core.windows.net/';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN cfpb;                                     -- bronze, silver, gold, default, information_schema
# MAGIC LIST '/Volumes/cfpb/bronze/landing/';                     -- _config/, complaints/, fdic/ (whatever ADF has written)
# MAGIC LIST '/Volumes/cfpb/bronze/landing/complaints/full/';

# COMMAND ----------

dbutils.widgets.text("catalog", "cfpb")
dbutils.widgets.text("landing_root", "/Volumes/cfpb/bronze/landing")
catalog = dbutils.widgets.get("catalog")
landing_root = dbutils.widgets.get("landing_root")

for schema in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
print("schemas ok")

# COMMAND ----------

import os
for sub in ("complaints/full", "complaints/incremental", "_config", "fdic"):
    p = f"{landing_root}/{sub}"
    if os.path.exists(p):
        print(f"{sub}/: {sorted(os.listdir(p))[:10]}")
    else:
        print(f"{sub}/: (not there yet)")

# COMMAND ----------

