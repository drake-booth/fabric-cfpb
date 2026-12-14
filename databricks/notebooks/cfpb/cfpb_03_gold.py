# Databricks notebook source
# MAGIC %md
# MAGIC # CFPB complaints gold: star schema + company risk-profile aggregates
# MAGIC Built from `silver.complaints` (excluding complaints the CFPB removed from public view).
# MAGIC If FDIC matching has run, each company also carries its institution type and FDIC entity.
# MAGIC
# MAGIC | Table | Grain |
# MAGIC |---|---|
# MAGIC | `gold.fact_complaint` | one row per complaint |
# MAGIC | `gold.dim_company`, `dim_product`, `dim_issue`, `dim_date` | dimensions |
# MAGIC | `gold.complaint_narrative` | complaint text for drill-through (only complaints with a published narrative) |
# MAGIC | `gold.agg_company_month` | company × month: volume, fraud share, timeliness, relief rates |
# MAGIC | `gold.agg_company_state` | company × state: all-time and last 12 months |
# MAGIC | `gold.agg_company_zip_month` | company × ZIP5 × month (ZIP-level map) |
# MAGIC | `gold.agg_peer_benchmark_month` | institution type × month: averages to compare a company against |

# COMMAND ----------

dbutils.widgets.text("catalog", "cfpb")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

from pyspark.sql import functions as F

silver = f"{catalog}.silver.complaints"
map_tbl = f"{catalog}.silver.company_institution_map"
G = lambda name: f"{catalog}.gold.{name}"

def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(G(name))

if not spark.catalog.tableExists(silver):
    dbutils.notebook.exit(f"skipped: {silver} not built yet")

c = spark.table(silver).where("NOT is_removed")

# COMMAND ----------

# Company dimension (+ FDIC link when available)
company_stats = c.groupBy("company").agg(
    F.count("*").alias("total_complaints"),
    F.min("date_received").alias("first_complaint_date"),
    F.max("date_received").alias("last_complaint_date"),
)
dim_company = company_stats.withColumn("company_key", F.xxhash64("company"))

if spark.catalog.tableExists(map_tbl):
    m = spark.table(map_tbl).select(
        "company", "institution_type", "match_method", "matched_institution_name", "rssdhcr", "lead_cert")
    dim_company = (dim_company.join(m, "company", "left")
        .withColumn("fdic_entity_key",
            F.when(F.col("institution_type") == "bank",
                   F.when(F.col("rssdhcr").isNotNull(), F.concat(F.lit("H"), F.col("rssdhcr")))
                    .otherwise(F.concat(F.lit("B"), F.col("lead_cert")))))
        .drop("rssdhcr", "lead_cert"))
else:
    dim_company = (dim_company
        .withColumn("institution_type", F.lit(None).cast("string"))
        .withColumn("match_method", F.lit(None).cast("string"))
        .withColumn("matched_institution_name", F.lit(None).cast("string"))
        .withColumn("fdic_entity_key", F.lit(None).cast("string")))
dim_company = dim_company.withColumn("institution_type", F.coalesce("institution_type", F.lit("not_yet_matched")))
save(dim_company, "dim_company")

dim_product = (c.select("product", "sub_product").distinct()
               .withColumn("product_key", F.xxhash64("product", "sub_product")))
save(dim_product, "dim_product")

dim_issue = (c.select("product", "issue", "sub_issue", "is_fraud_related").distinct()
             .groupBy("product", "issue", "sub_issue").agg(F.max("is_fraud_related").alias("is_fraud_related"))
             .withColumn("issue_key", F.xxhash64("product", "issue", "sub_issue")))
save(dim_issue, "dim_issue")

bounds = c.agg(F.min("date_received").alias("lo"), F.max("date_received").alias("hi")).first()
dim_date = (spark.sql(f"SELECT explode(sequence(DATE'{bounds['lo']}', DATE'{bounds['hi']}', INTERVAL 1 DAY)) AS date")
    .select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
        F.year("date").alias("year"), F.quarter("date").alias("quarter"),
        F.month("date").alias("month"), F.date_format("date", "MMM").alias("month_name"),
        F.trunc("date", "month").alias("month_start"),
        F.date_trunc("week", "date").cast("date").alias("week_start"),
        F.date_format("date", "E").alias("day_of_week")))
save(dim_date, "dim_date")

# COMMAND ----------

resp = F.lower(F.coalesce("company_response", F.lit("")))
fact = c.select(
    "complaint_id",
    F.date_format("date_received", "yyyyMMdd").cast("int").alias("date_key"),
    "date_received", "date_sent_to_company", "days_to_company",
    F.xxhash64("company").alias("company_key"),
    F.xxhash64("product", "sub_product").alias("product_key"),
    F.xxhash64("product", "issue", "sub_issue").alias("issue_key"),
    "state", "zip5", "zip3", "zip_precision", "submitted_via",
    "company_response", "company_public_response", "timely_response", "consumer_disputed",
    "has_narrative", "is_fraud_related", "is_older_american", "is_servicemember",
    (resp == "closed with monetary relief").alias("is_monetary_relief"),
    (resp == "closed with non-monetary relief").alias("is_non_monetary_relief"),
    resp.startswith("closed with explanation").alias("is_closed_with_explanation"),
    resp.isin("in progress", "").alias("is_in_progress"),
)
save(fact, "fact_complaint")
save(c.where("has_narrative").select("complaint_id", "narrative"), "complaint_narrative")

# COMMAND ----------

def rate(flag):
    return F.round(F.avg(F.col(flag).cast("double")), 4)

monthly = (fact.withColumn("month_start", F.trunc("date_received", "month"))
    .groupBy("company_key", "month_start")
    .agg(F.count("*").alias("complaints"),
         F.sum(F.col("is_fraud_related").cast("int")).alias("fraud_complaints"),
         rate("is_fraud_related").alias("fraud_share"),
         rate("timely_response").alias("timely_rate"),
         rate("is_monetary_relief").alias("monetary_relief_rate"),
         rate("is_non_monetary_relief").alias("non_monetary_relief_rate"),
         rate("is_closed_with_explanation").alias("explanation_only_rate"),
         F.sum(F.col("has_narrative").cast("int")).alias("with_narrative"),
         F.countDistinct("state").alias("states")))
save(monthly, "agg_company_month")

latest = fact.agg(F.max("date_received")).first()[0]
last12 = F.col("date_received") > F.add_months(F.lit(latest), -12)
by_state = (fact.where(F.col("state").isNotNull())
    .groupBy("company_key", "state")
    .agg(F.count("*").alias("complaints_all_time"),
         F.sum(last12.cast("int")).alias("complaints_last_12m"),
         F.sum(F.col("is_fraud_related").cast("int")).alias("fraud_complaints_all_time"),
         F.sum((last12 & F.col("is_fraud_related")).cast("int")).alias("fraud_complaints_last_12m")))
save(by_state, "agg_company_state")

by_zip = (fact.where(F.col("zip5").isNotNull())
    .withColumn("month_start", F.trunc("date_received", "month"))
    .groupBy("company_key", "zip5", "state", "month_start")
    .agg(F.count("*").alias("complaints"),
         F.sum(F.col("is_fraud_related").cast("int")).alias("fraud_complaints")))
save(by_zip, "agg_company_zip_month")

peers = (monthly.join(spark.table(G("dim_company")).select("company_key", "institution_type"), "company_key")
    .groupBy("institution_type", "month_start")
    .agg(F.sum("complaints").alias("complaints"),
         F.countDistinct("company_key").alias("companies"),
         F.round(F.sum("fraud_complaints") / F.sum("complaints"), 4).alias("fraud_share"),
         F.round(F.expr("percentile_approx(timely_rate, 0.5)"), 4).alias("median_company_timely_rate"),
         F.round(F.expr("percentile_approx(monetary_relief_rate, 0.5)"), 4).alias("median_company_monetary_relief_rate")))
save(peers, "agg_peer_benchmark_month")

# COMMAND ----------

display(
    spark.table(G("dim_company")).orderBy(F.desc("total_complaints"))
    .select("company", "institution_type", "match_method", "matched_institution_name", "total_complaints").limit(20)
)
