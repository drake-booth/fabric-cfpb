# Databricks notebook source
# MAGIC %md
# MAGIC # CFPB complaints bronze: 
# MAGIC Two modes, both reading the same CSV layout:
# MAGIC - **full**: the complete database ZIP that ADF unzipped to `landing/complaints/full/snapshot_date=<run_date>/`
# MAGIC - **incremental**: the API export for a date window at `landing/complaints/incremental/run_date=<run_date>/`
# MAGIC
# MAGIC Every value is kept as a string. Rerunning the same mode + run_date replaces that load.
# MAGIC If ADF passes `expected_count` (the API's own count for the window), the row count must match it.

# COMMAND ----------

dbutils.widgets.text("mode", "incremental")         
dbutils.widgets.text("run_date", "")
dbutils.widgets.text("expected_count", "-1")         
dbutils.widgets.text("full_path", "")                
dbutils.widgets.text("catalog", "cfpb")
dbutils.widgets.text("landing_root", "/Volumes/cfpb/bronze/landing")
dbutils.widgets.text("keep_full_snapshots", "2")
dbutils.widgets.text("keep_incremental_days", "60")

from datetime import date
mode = dbutils.widgets.get("mode").strip().lower()
run_date = dbutils.widgets.get("run_date") or date.today().isoformat()
expected = int(dbutils.widgets.get("expected_count") or -1)
full_path = dbutils.widgets.get("full_path").strip()
catalog = dbutils.widgets.get("catalog")
landing_root = dbutils.widgets.get("landing_root")
keep_full = int(dbutils.widgets.get("keep_full_snapshots"))
keep_inc_days = int(dbutils.widgets.get("keep_incremental_days"))
assert mode in ("incremental", "full"), f"mode must be incremental or full, got {mode!r}"
print(f"mode={mode} run_date={run_date} expected_count={expected}")

# COMMAND ----------

import os
from pyspark.sql import functions as F
from cfpb_lib import read_complaints_csv

target = f"{catalog}.bronze.complaints_raw"

if mode == "full":
    path = full_path or f"{landing_root}/complaints/full/snapshot_date={run_date}/"
else:
    path = f"{landing_root}/complaints/incremental/run_date={run_date}/"

if not os.path.exists(path):
    raise FileNotFoundError(f"No landing data at {path}. Did the ADF copy for this run succeed?")

files = [os.path.join(path, f) for f in os.listdir(path)] if os.path.isdir(path) else [path]
total_bytes = sum(os.path.getsize(f) for f in files if os.path.isfile(f))

# COMMAND ----------

if total_bytes == 0:
    # The API returns an empty body when no complaints match the window.
    rows = 0
    df = None
else:
    df = read_complaints_csv(spark, path)
    rows = df.count()

if expected >= 0 and rows != expected:
    raise ValueError(
        f"Row count mismatch: read {rows} complaints from {path}, but the API reported {expected} for this window. "
        "The export was cut short or the window changed between calls; rerun this window in ADF."
    )

if df is None or rows == 0:
    dbutils.notebook.exit(f"0 complaints for {mode} {run_date}; nothing to load")

ids = df.agg(F.countDistinct("complaint_id").alias("ids"), F.sum(F.col("complaint_id").isNull().cast("int")).alias("null_ids")).first()
print(f"{rows} rows, {ids['ids']} distinct complaint_id, {ids['null_ids']} without an id")
if ids["null_ids"]:
    print("WARNING: rows without complaint_id will be dropped in silver. A large number usually means a CSV parsing problem.")

# COMMAND ----------

out = (df.withColumn("_mode", F.lit(mode))
         .withColumn("_run_date", F.lit(run_date).cast("date"))
         .withColumn("_ingested_at", F.current_timestamp()))

writer = out.write.format("delta").option("mergeSchema", "true")
if spark.catalog.tableExists(target):
    writer.mode("overwrite").option("replaceWhere", f"_mode = '{mode}' AND _run_date = DATE'{run_date}'").saveAsTable(target)
else:
    writer.mode("append").saveAsTable(target)
print(f"loaded {rows} rows into {target}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Retention
# MAGIC Full snapshots are the whole database (millions of rows each), so bronze keeps only the latest few.
# MAGIC Incremental loads are small and kept for `keep_incremental_days`. Silver holds the complete history.

# COMMAND ----------

from delta.tables import DeltaTable

bt = DeltaTable.forName(spark, target)
full_dates = [r[0] for r in spark.table(target).where("_mode = 'full'").select("_run_date").distinct().orderBy(F.desc("_run_date")).collect()]
if len(full_dates) > keep_full:
    cutoff = full_dates[keep_full - 1]
    bt.delete(f"_mode = 'full' AND _run_date < DATE'{cutoff}'")
    print(f"removed full snapshots older than {cutoff}")
bt.delete(f"_mode = 'incremental' AND _run_date < date_sub(DATE'{run_date}', {keep_inc_days})")