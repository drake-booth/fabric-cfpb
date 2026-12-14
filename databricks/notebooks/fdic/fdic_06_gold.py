# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # FDIC gold: institutions and complaints per $1B deposits
# MAGIC - **`gold.dim_institution`**: one row per matched entity (holding company or bank) with latest size.
# MAGIC - **`gold.fact_institution_quarter`**: assets/deposits per entity per quarter-end (holding = sum of its banks).
# MAGIC - **`gold.agg_company_complaints_per_deposits`**: bank complaints per company per quarter, divided by that
# MAGIC   entity's deposits as of the quarter (or the latest earlier quarter if the current one isn't published yet).

# COMMAND ----------

dbutils.widgets.text("catalog", "cfpb")
dbutils.widgets.text("complaints_table", "cfpb.silver.complaints")
dbutils.widgets.text("company_column", "company")
dbutils.widgets.text("date_column", "date_received")

catalog = dbutils.widgets.get("catalog")
complaints_table = dbutils.widgets.get("complaints_table")
company_column = dbutils.widgets.get("company_column")
date_column = dbutils.widgets.get("date_column")

# COMMAND ----------

from pyspark.sql import functions as F, Window
from fdic_lib import table

required = [table(catalog, "silver", t) for t in
            ("company_institution_map", "fdic_institution_latest", "fdic_financials_quarterly")]
missing = [t for t in required if not spark.catalog.tableExists(t)]
if missing:
    # Normal on the very first runs: weekly creates institutions, monthly creates financials.
    dbutils.notebook.exit(f"skipped: waiting for {', '.join(missing)}")

cmap = spark.table(table(catalog, "silver", "company_institution_map"))
inst = spark.table(table(catalog, "silver", "fdic_institution_latest"))
fin = spark.table(table(catalog, "silver", "fdic_financials_quarterly"))
failures_tbl = table(catalog, "silver", "fdic_failures")

# Entity key: everything rolls up to the holding company when there is one, so complaints
# filed against "Wells Fargo Bank, N.A." and "WELLS FARGO & COMPANY" land on the same entity.
# Banks without a holding company stand alone (keyed by cert).
bank_links = cmap.where("institution_type = 'bank' AND (rssdhcr IS NOT NULL OR lead_cert IS NOT NULL)").withColumn(
    "entity_key",
    F.when(F.col("rssdhcr").isNotNull(), F.concat(F.lit("H"), F.col("rssdhcr")))
     .otherwise(F.concat(F.lit("B"), F.col("lead_cert"))),
)

# Display name and lead (largest) bank for every possible entity.
entity_info = (
    inst.where(F.col("rssdhcr").isNotNull())
    .groupBy("rssdhcr")
    .agg(F.max_by("holding_company_name", "total_assets_usd").alias("institution_name"),
         F.max_by("cert", "total_assets_usd").alias("lead_cert"))
    .select(F.concat(F.lit("H"), F.col("rssdhcr")).alias("entity_key"), F.lit("holding").alias("entity_level"),
            "rssdhcr", "lead_cert", "institution_name")
    .unionByName(
        inst.where(F.col("rssdhcr").isNull())
        .select(F.concat(F.lit("B"), F.col("cert")).alias("entity_key"), F.lit("bank").alias("entity_level"),
                F.lit(None).cast("bigint").alias("rssdhcr"), F.col("cert").alias("lead_cert"),
                F.col("name").alias("institution_name")))
)

# COMMAND ----------

# Quarterly size per entity. Holding companies = sum of their banks (current holding-company
# membership from institution_latest; acquisitions mid-history are approximated).
cert_q = fin.join(inst.select("cert", "rssdhcr"), "cert", "left")

holding_q = (cert_q.where(F.col("rssdhcr").isNotNull())
    .groupBy(F.concat(F.lit("H"), F.col("rssdhcr")).alias("entity_key"), "report_date")
    .agg(F.sum("total_assets_usd").alias("total_assets_usd"),
         F.sum("total_deposits_usd").alias("total_deposits_usd"),
         F.sum("net_income_usd").alias("net_income_usd"),
         F.countDistinct("cert").alias("bank_count")))

bank_q = (cert_q
    .select(F.concat(F.lit("B"), F.col("cert")).alias("entity_key"), "report_date",
            "total_assets_usd", "total_deposits_usd", "net_income_usd", F.lit(1).cast("long").alias("bank_count")))

needed = bank_links.select("entity_key").distinct()
fact_q = holding_q.unionByName(bank_q).join(needed, "entity_key")
fact_q.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(table(catalog, "gold", "fact_institution_quarter"))

# COMMAND ----------

latest_q = (fact_q
    .withColumn("rn", F.row_number().over(Window.partitionBy("entity_key").orderBy(F.desc("report_date"))))
    .where("rn = 1").drop("rn"))

failed_certs = (spark.table(failures_tbl).select("cert", "failure_date")
                if spark.catalog.tableExists(failures_tbl)
                else spark.createDataFrame([], "cert bigint, failure_date date"))

dim = (
    bank_links.groupBy("entity_key").agg(F.collect_set("company").alias("cfpb_company_names"))
    .join(entity_info, "entity_key", "left")
    .join(inst.select(F.col("cert").alias("lead_cert"), "state", "city", "primary_regulator",
                      "charter_class", "website", "is_active"), "lead_cert", "left")
    .join(latest_q.select("entity_key", F.col("report_date").alias("size_as_of"),
                          "total_assets_usd", "total_deposits_usd", "bank_count"), "entity_key", "left")
    .join(failed_certs.withColumnRenamed("cert", "lead_cert"), "lead_cert", "left")
    .withColumn("size_band", F.when(F.col("total_assets_usd") >= 250e9, "Very large ($250B+)")
                              .when(F.col("total_assets_usd") >= 100e9, "Large ($100B-250B)")
                              .when(F.col("total_assets_usd") >= 10e9, "Regional ($10B-100B)")
                              .when(F.col("total_assets_usd") >= 1e9, "Community ($1B-10B)")
                              .otherwise("Small (<$1B)"))
)
dim.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(table(catalog, "gold", "dim_institution"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Complaints per $1B deposits
# MAGIC As-of join: each complaint quarter uses that quarter's deposits, or the latest earlier
# MAGIC quarter if the FDIC hasn't published it yet (financials post weeks after quarter end).

# COMMAND ----------

if not spark.catalog.tableExists(complaints_table):
    dbutils.notebook.exit(f"dim/fact built; skipped complaints aggregate: {complaints_table} not found")

complaints_q = (
    spark.table(complaints_table)
    .select(F.col(company_column).alias("company"), F.to_date(F.col(date_column)).alias("d"))
    .where(F.col("d").isNotNull())
    .withColumn("quarter_end", F.last_day(F.add_months(F.date_trunc("quarter", "d").cast("date"), 2)))
    .groupBy("company", "quarter_end").agg(F.count("*").alias("complaints"))
    .join(bank_links.select("company", "entity_key"), "company")
    .groupBy("entity_key", "quarter_end").agg(F.sum("complaints").alias("complaints"))
)

c = complaints_q.alias("c")
f = fact_q.select("entity_key", "report_date", "total_deposits_usd").alias("f")
asof = (
    c.join(f, (F.col("c.entity_key") == F.col("f.entity_key")) & (F.col("f.report_date") <= F.col("c.quarter_end")), "left")
    .select("c.*", "f.report_date", "f.total_deposits_usd")
    .withColumn("rn", F.row_number().over(
        Window.partitionBy("entity_key", "quarter_end").orderBy(F.desc_nulls_last("report_date"))))
    .where("rn = 1").drop("rn")
    .withColumnRenamed("report_date", "deposits_as_of")
    .withColumn("complaints_per_1b_deposits",
                F.when(F.col("total_deposits_usd") > 0,
                       F.round(F.col("complaints") / (F.col("total_deposits_usd") / 1e9), 3)))
    .join(dim.select("entity_key", "institution_name", "size_band"), "entity_key", "left")
)

asof.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(table(catalog, "gold", "agg_company_complaints_per_deposits"))

# Ranking for the most recent quarter that has published deposits.
# Rates for tiny banks are noisy (3 complaints at a $50M bank = 60 per $1B), so the
# ranking only includes entities with at least 25 complaints in the quarter.
agg = spark.table(table(catalog, "gold", "agg_company_complaints_per_deposits"))
latest_full_q = agg.where("deposits_as_of = quarter_end").agg(F.max("quarter_end")).first()[0]
display(
    agg.where((F.col("quarter_end") == F.lit(latest_full_q)) & (F.col("complaints") >= 25))
    .orderBy(F.desc("complaints_per_1b_deposits")).limit(25)
)

# COMMAND ----------

