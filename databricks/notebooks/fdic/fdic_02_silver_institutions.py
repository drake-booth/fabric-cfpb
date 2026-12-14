# Databricks notebook source
# MAGIC %md
# MAGIC # FDIC silver: institutions
# MAGIC Two outputs from this run's institutions snapshot:
# MAGIC - **`silver.fdic_institution_latest`**: one typed row per institution, replaced every run (includes latest assets/deposits).
# MAGIC - **`silver.fdic_institution_scd2`**: history of identity attributes (name, holding company, status, location, charter).
# MAGIC   A new version opens only when one of those attributes changes, so renames, holding-company moves
# MAGIC   and closures are kept over time.
# MAGIC
# MAGIC Dollar amounts are converted from FDIC's $ thousands to dollars.

# COMMAND ----------

dbutils.widgets.text("run_date", "")
dbutils.widgets.text("catalog", "cfpb")
from datetime import date
run_date = dbutils.widgets.get("run_date") or date.today().isoformat()
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

from pyspark.sql import functions as F
from fdic_lib import table, try_cast, parse_date, thousands_to_usd, ensure_columns

bronze = table(catalog, "bronze", "fdic_institutions_raw")
latest_tbl = table(catalog, "silver", "fdic_institution_latest")
scd2_tbl = table(catalog, "silver", "fdic_institution_scd2")

if not spark.catalog.tableExists(bronze) or spark.table(bronze).where(F.col("_run_date") == run_date).limit(1).count() == 0:
    dbutils.notebook.exit(f"skipped: no institutions snapshot for {run_date}")

# COMMAND ----------

raw = ensure_columns(
    spark.table(bronze).where(F.col("_run_date") == run_date),
    ["NAME", "NAMEHCR", "RSSDHCR", "FED_RSSD", "ACTIVE", "STALP", "STNAME", "CITY", "ZIP", "BKCLASS", "REGAGNT",
     "WEBADDR", "OFFICES", "PARCERT", "ESTYMD", "INSDATE", "ENDEFYMD", "REPDTE", "ASSET", "DEP"])

def opt(col_name, expr):
    # Missing API fields were added as null strings above, so every expression yields a typed column.
    return expr

typed = raw.select(
    try_cast("CERT", "bigint").alias("cert"),
    F.trim(F.col("NAME")).alias("name"),
    opt("NAMEHCR", F.nullif(F.trim(F.col("NAMEHCR")), F.lit(""))).alias("holding_company_name"),
    opt("RSSDHCR", F.nullif(try_cast("RSSDHCR", "bigint"), F.lit(0))).alias("rssdhcr"),
    opt("FED_RSSD", try_cast("FED_RSSD", "bigint")).alias("fed_rssd"),
    (try_cast("ACTIVE", "int") == 1).alias("is_active"),
    opt("STALP", F.upper(F.col("STALP"))).alias("state"),
    opt("STNAME", F.col("STNAME")).alias("state_name"),
    opt("CITY", F.col("CITY")).alias("city"),
    opt("ZIP", F.lpad(F.col("ZIP"), 5, "0")).alias("zip5"),
    opt("BKCLASS", F.col("BKCLASS")).alias("charter_class"),
    opt("REGAGNT", F.col("REGAGNT")).alias("primary_regulator"),
    opt("WEBADDR", F.col("WEBADDR")).alias("website"),
    opt("OFFICES", try_cast("OFFICES", "int")).alias("offices"),
    opt("PARCERT", F.nullif(try_cast("PARCERT", "bigint"), F.lit(0))).alias("parent_cert"),
    opt("ESTYMD", parse_date("ESTYMD")).alias("established_date"),
    opt("INSDATE", parse_date("INSDATE")).alias("insured_date"),
    opt("ENDEFYMD", parse_date("ENDEFYMD")).alias("end_effective_date"),
    opt("REPDTE", parse_date("REPDTE")).alias("financials_as_of"),
    opt("ASSET", thousands_to_usd("ASSET")).alias("total_assets_usd"),
    opt("DEP", thousands_to_usd("DEP")).alias("total_deposits_usd"),
    F.col("_run_date").alias("snapshot_date"),
).where(F.col("cert").isNotNull()).dropDuplicates(["cert"])

typed.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(latest_tbl)
print(f"{typed.count()} institutions -> {latest_tbl}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD2 on identity attributes
# MAGIC Assets and deposits are deliberately **not** tracked here (they change every quarter and live in
# MAGIC `silver.fdic_financials_quarterly`). Tracking them would open a new version for almost every bank every run.

# COMMAND ----------

from delta.tables import DeltaTable

tracked = ["name", "holding_company_name", "rssdhcr", "is_active", "state", "city",
           "zip5", "charter_class", "primary_regulator", "parent_cert"]

incoming = typed.select(
    "cert", *tracked,
    F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in tracked]), 256).alias("row_hash"),
)

if not spark.catalog.tableExists(scd2_tbl):
    (incoming
        .withColumn("effective_from", F.lit(run_date).cast("date"))
        .withColumn("effective_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
        .write.format("delta").saveAsTable(scd2_tbl))
    print(f"Initial load of {scd2_tbl}")
else:
    target = DeltaTable.forName(spark, scd2_tbl)
    current = spark.table(scd2_tbl).where("is_current").select("cert", F.col("row_hash").alias("current_hash"))

    # Rows whose attributes changed need two actions: close the old version and insert a new one.
    # The classic trick: stage changed rows twice, once with merge_key = cert (matches -> close)
    # and once with merge_key = NULL (never matches -> insert as the new current version).
    changed = incoming.join(current, "cert").where(F.col("row_hash") != F.col("current_hash")).drop("current_hash")
    n_changed = changed.count()   # count before the merge; afterwards the table already holds the new versions
    staged = (
        incoming.withColumn("merge_key", F.col("cert"))
        .unionByName(changed.withColumn("merge_key", F.lit(None).cast("bigint")))
    )

    insert_values = {c: f"s.{c}" for c in ["cert", *tracked, "row_hash"]}
    insert_values.update({
        "effective_from": f"DATE'{run_date}'",
        "effective_to": "CAST(NULL AS DATE)",
        "is_current": "true",
    })

    (target.alias("t")
        .merge(staged.alias("s"), "t.cert = s.merge_key AND t.is_current")
        .whenMatchedUpdate(
            condition="t.row_hash <> s.row_hash",
            set={"is_current": "false", "effective_to": f"date_sub(DATE'{run_date}', 1)"},
        )
        .whenNotMatchedInsert(values=insert_values)
        .execute())

    print(f"SCD2 merge done: {n_changed} institutions changed in this snapshot")

# COMMAND ----------

display(
    spark.table(scd2_tbl).groupBy("is_current").count()
)
