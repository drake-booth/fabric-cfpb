# Databricks notebook source
# MAGIC %md
# MAGIC # FDIC silver: failures and structure history
# MAGIC - **`silver.fdic_failures`**: small table, fully replaced from each weekly snapshot.
# MAGIC - **`silver.fdic_history_events`**: mergers, renames, charter changes. Each run pulls a lookback window,
# MAGIC   so events are de-duplicated on a hash of the full record. The raw column set is kept as-is
# MAGIC   (inspect it, then pick the columns you want to model).

# COMMAND ----------

dbutils.widgets.text("run_date", "")
dbutils.widgets.text("catalog", "cfpb")
from datetime import date
run_date = dbutils.widgets.get("run_date") or date.today().isoformat()
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from fdic_lib import table, try_cast, parse_date, thousands_to_usd, ensure_columns

def run_rows(name):
    t = table(catalog, "bronze", f"fdic_{name}_raw")
    if not spark.catalog.tableExists(t):
        return None
    df = spark.table(t).where(F.col("_run_date") == run_date)
    return df if df.limit(1).count() else None

# COMMAND ----------

failures = run_rows("failures")
if failures is None:
    print(f"failures: nothing for {run_date}, skipped")
else:
    failures = ensure_columns(failures, ["CITYST", "RESTYPE", "RESTYPE1", "SAVR", "QBFASSET", "QBFDEP", "COST"])
    opt = lambda c, e: e
    (failures.select(
        try_cast("CERT", "bigint").alias("cert"),
        F.col("NAME").alias("name"),
        opt("CITYST", F.col("CITYST")).alias("city_state"),
        parse_date("FAILDATE").alias("failure_date"),
        opt("RESTYPE", F.col("RESTYPE")).alias("resolution_type"),
        opt("RESTYPE1", F.col("RESTYPE1")).alias("resolution_detail"),
        opt("SAVR", F.col("SAVR")).alias("insurance_fund"),
        opt("QBFASSET", thousands_to_usd("QBFASSET")).alias("assets_at_failure_usd"),
        opt("QBFDEP", thousands_to_usd("QBFDEP")).alias("deposits_at_failure_usd"),
        opt("COST", thousands_to_usd("COST")).alias("estimated_loss_usd"),
        F.col("_run_date").alias("snapshot_date"),
     )
     .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .saveAsTable(table(catalog, "silver", "fdic_failures")))
    print("failures replaced")

# COMMAND ----------

history = run_rows("history")
hist_tbl = table(catalog, "silver", "fdic_history_events")
if history is None:
    print(f"history: nothing for {run_date}, skipped")
else:
    business_cols = [c for c in history.columns if not c.startswith("_")]
    events = (
        history
        .withColumn("event_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("<null>")) for c in sorted(business_cols)]), 256))
        .withColumn("cert_id", try_cast("CERT", "bigint"))
        .withColumn("procdate", parse_date("PROCDATE") if "PROCDATE" in history.columns else F.lit(None).cast("date"))
        .withColumnRenamed("_run_date", "first_seen_run_date")
        .drop("_ingested_at", "_source_file")
        .dropDuplicates(["event_hash"])
    )
    if not spark.catalog.tableExists(hist_tbl):
        events.write.format("delta").saveAsTable(hist_tbl)
    else:
        (DeltaTable.forName(spark, hist_tbl).alias("t")
            .merge(events.alias("s"), "t.event_hash = s.event_hash")
            .whenNotMatchedInsertAll()
            .execute())
    print(f"history events merged into {hist_tbl}")
