# Databricks notebook source
# MAGIC %md
# MAGIC # FDIC bronze: landing JSON -> bronze tables
# MAGIC For each endpoint in this run's frequency, reads `landing/fdic/<endpoint>/run_date=<run_date>/`,
# MAGIC flattens the API pages into one row per record (all values kept as strings), checks the row
# MAGIC count against the API's `meta.total`, and writes `bronze.fdic_<endpoint>_raw`.
# MAGIC
# MAGIC Idempotent: rerunning a run_date replaces that run_date's rows.

# COMMAND ----------

dbutils.widgets.text("run_date", "")
dbutils.widgets.text("frequency", "all")
dbutils.widgets.text("catalog", "cfpb")
dbutils.widgets.text("landing_root", "/Volumes/cfpb/bronze/landing")

from datetime import date
run_date = dbutils.widgets.get("run_date") or date.today().isoformat()
frequency = dbutils.widgets.get("frequency") or "all"
catalog = dbutils.widgets.get("catalog")
landing_root = dbutils.widgets.get("landing_root")
print(f"run_date={run_date} frequency={frequency}")

# COMMAND ----------

import os
from pyspark.sql import functions as F
from fdic_lib import load_config, read_fdic_response, table

endpoints = load_config(landing_root, frequency)
results = []

for ep in endpoints:
    name = ep["endpoint"]
    path = f"{landing_root}/{ep['sink_folder']}/run_date={run_date}/"
    target = table(catalog, "bronze", f"fdic_{name}_raw")

    if not os.path.exists(path):
        print(f"[{name}] no landing folder for {run_date} -> skipped")
        results.append((name, "skipped_no_files", 0, None))
        continue

    df = read_fdic_response(spark, path)

    # Completeness check: every page carries meta.total; the records we read must match it.
    stats = df.agg(F.count("*").alias("rows"), F.max("_api_total").alias("api_total")).first()
    rows, api_total = stats["rows"], stats["api_total"]
    if api_total is not None and rows != api_total:
        raise ValueError(
            f"[{name}] read {rows} records but the API reported {api_total}. "
            "A page is missing or duplicated; check the ADF copy for this run before continuing."
        )
    # Offset paging over a sort key with ties can repeat a record on one page and skip
    # another, which leaves the total unchanged. Exact duplicate records reveal that.
    distinct_rows = df.drop("_api_total", "_source_file").distinct().count()
    if distinct_rows < rows:
        raise ValueError(
            f"[{name}] {rows - distinct_rows} duplicate records across pages, so others were likely skipped. "
            "Use a more unique sort_by for this endpoint in fdic_sources.json and rerun the copy."
        )

    out = (
        df.drop("_api_total")
          .withColumn("_run_date", F.lit(run_date).cast("date"))
          .withColumn("_ingested_at", F.current_timestamp())
    )

    writer = out.write.format("delta").option("mergeSchema", "true")
    if spark.catalog.tableExists(target):
        writer.mode("overwrite").option("replaceWhere", f"_run_date = DATE'{run_date}'").saveAsTable(target)
    else:
        writer.mode("append").saveAsTable(target)

    print(f"[{name}] {rows} rows -> {target}")
    results.append((name, "loaded", rows, api_total))

display(spark.createDataFrame(results, "endpoint string, status string, rows long, api_total long"))
