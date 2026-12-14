# Databricks notebook source
# MAGIC %md
# MAGIC # FDIC silver: quarterly financials
# MAGIC Upserts `silver.fdic_financials_quarterly` at the grain **one row per bank (cert) per quarter-end (report_date)**.
# MAGIC Each run re-pulls a lookback window, so amended Call Reports overwrite the earlier values.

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

bronze = table(catalog, "bronze", "fdic_financials_raw")
target_tbl = table(catalog, "silver", "fdic_financials_quarterly")

if not spark.catalog.tableExists(bronze) or spark.table(bronze).where(F.col("_run_date") == run_date).limit(1).count() == 0:
    dbutils.notebook.exit(f"skipped: no financials for {run_date}")

raw = ensure_columns(spark.table(bronze).where(F.col("_run_date") == run_date),
                     ["ASSET", "DEP", "DEPDOM", "NETINC", "EQ", "LNLSNET", "ROA", "ROE"])

def opt(col_name, expr):
    return expr

typed = (
    raw.select(
        try_cast("CERT", "bigint").alias("cert"),
        parse_date("REPDTE").alias("report_date"),
        opt("ASSET", thousands_to_usd("ASSET")).alias("total_assets_usd"),
        opt("DEP", thousands_to_usd("DEP")).alias("total_deposits_usd"),
        opt("DEPDOM", thousands_to_usd("DEPDOM")).alias("domestic_deposits_usd"),
        opt("NETINC", thousands_to_usd("NETINC")).alias("net_income_usd"),
        opt("EQ", thousands_to_usd("EQ")).alias("total_equity_usd"),
        opt("LNLSNET", thousands_to_usd("LNLSNET")).alias("net_loans_usd"),
        opt("ROA", try_cast("ROA", "double")).alias("roa_pct"),
        opt("ROE", try_cast("ROE", "double")).alias("roe_pct"),
        F.col("_run_date").alias("loaded_run_date"),
    )
    .where(F.col("cert").isNotNull() & F.col("report_date").isNotNull())
    .dropDuplicates(["cert", "report_date"])
)

bad_dates = raw.count() - typed.count()
if bad_dates:
    print(f"WARNING: {bad_dates} rows dropped (missing CERT or unparseable REPDTE). Check REPDTE format in bronze.")

# COMMAND ----------

if not spark.catalog.tableExists(target_tbl):
    typed.write.format("delta").partitionBy("report_date").saveAsTable(target_tbl)
else:
    (DeltaTable.forName(spark, target_tbl).alias("t")
        .merge(typed.alias("s"), "t.cert = s.cert AND t.report_date = s.report_date")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

display(
    spark.table(target_tbl)
    .groupBy("report_date")
    .agg(F.count("*").alias("banks"), F.round(F.sum("total_deposits_usd") / 1e12, 2).alias("deposits_trillions"))
    .orderBy(F.desc("report_date"))
)
