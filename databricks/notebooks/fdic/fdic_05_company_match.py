# Databricks notebook source
# MAGIC %md
# MAGIC # Company matching: CFPB companies -> FDIC institutions
# MAGIC Links every distinct `company` in the complaints to an FDIC **holding company** (preferred) or a single **bank**,
# MAGIC or labels it as a non-bank type.
# MAGIC
# MAGIC Order of precedence:
# MAGIC 1. **Manual override** (`silver.company_institution_override`)
# MAGIC 2. **Exact match** on normalized names
# MAGIC 3. **Fuzzy match** (edit distance + token overlap), auto-accepted at >= `auto_threshold`
# MAGIC 4. Otherwise **unmatched**, classified by keywords (credit bureau, debt collector, ...)
# MAGIC
# MAGIC Fuzzy candidates between `review_threshold` and `auto_threshold` go to `silver.company_institution_review`
# MAGIC for a human to confirm (add the good ones to the override table).

# COMMAND ----------

dbutils.widgets.text("catalog", "cfpb")
dbutils.widgets.text("complaints_table", "cfpb.silver.complaints")
dbutils.widgets.text("company_column", "company")
dbutils.widgets.text("auto_threshold", "0.90")
dbutils.widgets.text("review_threshold", "0.80")

catalog = dbutils.widgets.get("catalog")
complaints_table = dbutils.widgets.get("complaints_table")
company_column = dbutils.widgets.get("company_column")
auto_threshold = float(dbutils.widgets.get("auto_threshold"))
review_threshold = float(dbutils.widgets.get("review_threshold"))

# COMMAND ----------

from pyspark.sql import functions as F, Window
from fdic_lib import table, normalize_name, similarity, classify_non_bank

inst_tbl = table(catalog, "silver", "fdic_institution_latest")
if not spark.catalog.tableExists(inst_tbl):
    dbutils.notebook.exit(f"skipped: {inst_tbl} not built yet (run the weekly load first)")
inst = spark.table(inst_tbl)

if not spark.catalog.tableExists(complaints_table):
    dbutils.notebook.exit(f"skipped: {complaints_table} does not exist yet")

companies = (
    spark.table(complaints_table)
    .groupBy(F.col(company_column).alias("company"))
    .agg(F.count("*").alias("complaint_count"))
    .where(F.col("company").isNotNull())
    .withColumn("norm_company", normalize_name(F.col("company")))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Candidate entities
# MAGIC CFPB usually names the parent company ("JPMORGAN CHASE & CO."), which lines up with FDIC's
# MAGIC holding-company name (`NAMEHCR`), so holding companies are offered first. Single banks are a
# MAGIC second level for independent banks and for complaints filed against a specific bank name.

# COMMAND ----------

holding = (
    inst.where(F.col("rssdhcr").isNotNull() & F.col("holding_company_name").isNotNull())
    .groupBy("rssdhcr")
    .agg(
        F.max_by("holding_company_name", "total_assets_usd").alias("entity_name"),
        F.max_by("cert", "total_assets_usd").alias("lead_cert"),
        F.max(F.col("is_active").cast("int")).cast("boolean").alias("is_active"),
        F.sum(F.when(F.col("is_active"), F.col("total_deposits_usd"))).alias("deposits_usd"),
    )
    .withColumn("entity_level", F.lit("holding"))
)

banks = inst.select(
    F.col("rssdhcr"),
    F.col("name").alias("entity_name"),
    F.col("cert").alias("lead_cert"),
    "is_active",
    F.col("total_deposits_usd").alias("deposits_usd"),
).withColumn("entity_level", F.lit("bank"))

entities = (
    holding.unionByName(banks)
    .withColumn("norm_entity", normalize_name(F.col("entity_name")))
    .where(F.length("norm_entity") > 0)
    # Preference when several entities share a normalized name:
    # holding over bank, active over closed, bigger over smaller.
    .withColumn("pref_rank", F.row_number().over(
        Window.partitionBy("norm_entity").orderBy(
            F.when(F.col("entity_level") == "holding", 0).otherwise(1),
            F.when(F.col("is_active"), 0).otherwise(1),
            F.desc_nulls_last("deposits_usd"),
        )))
    # Blocking key for fuzzy matching: first 3 letters. Tolerates typos after the
    # third character ("CAPITOL ONE" still meets "CAPITAL ONE").
    .withColumn("block_key", F.substring("norm_entity", 1, 3))
)

# COMMAND ----------

# 1. Manual overrides
override_tbl = table(catalog, "silver", "company_institution_override")
overrides = (
    spark.table(override_tbl).select(
        "company",
        F.col("rssdhcr").alias("o_rssdhcr"),
        F.col("cert").alias("o_cert"),
        F.col("institution_type").alias("o_type"),
    )
    if spark.catalog.tableExists(override_tbl)
    else spark.createDataFrame([], "company string, o_rssdhcr bigint, o_cert bigint, o_type string")
)

# 2. Exact normalized-name match (best entity per name)
exact = (
    companies.join(entities.where("pref_rank = 1"), companies.norm_company == entities.norm_entity)
    .select(
        "company", "entity_level", "entity_name", "rssdhcr", "lead_cert",
        F.lit(1.0).alias("match_score"), F.lit("exact_normalized").alias("match_method"),
    )
)

# 3. Fuzzy match for the rest. "Blocking" on the first 3 letters keeps this from comparing
#    every company with every bank (thousands x tens of thousands).
remaining = companies.join(exact.select("company"), "company", "left_anti").join(overrides.select("company"), "company", "left_anti")
fuzzy_all = (
    remaining.withColumn("block_key", F.substring("norm_company", 1, 3))
    .join(entities.where("pref_rank = 1"), "block_key")
    .withColumn("match_score", similarity(F.col("norm_company"), F.col("norm_entity")))
    .where(F.col("match_score") >= review_threshold)
    .withColumn("rn", F.row_number().over(
        Window.partitionBy("company").orderBy(
            F.desc("match_score"),
            F.when(F.col("entity_level") == "holding", 0).otherwise(1),
            F.desc_nulls_last("deposits_usd"))))
    .where("rn = 1")
    .select("company", "complaint_count", "norm_company", "entity_level", "entity_name", "norm_entity",
            "rssdhcr", "lead_cert", "match_score")
)

fuzzy_accepted = (
    fuzzy_all.where(F.col("match_score") >= auto_threshold)
    .select("company", "entity_level", "entity_name", "rssdhcr", "lead_cert", "match_score",
            F.lit("fuzzy_auto").alias("match_method"))
)

review = fuzzy_all.where(F.col("match_score") < auto_threshold).orderBy(F.desc("complaint_count"))

# COMMAND ----------

# Combine: override > exact > fuzzy_auto > unmatched
override_rows = (
    companies.join(overrides, "company")
    .join(entities.where("entity_level = 'holding'").select(
              F.col("rssdhcr").alias("o_rssdhcr"), F.col("entity_name").alias("h_name"), F.col("lead_cert").alias("h_cert")),
          "o_rssdhcr", "left")
    .join(banks.select(F.col("lead_cert").alias("o_cert"), F.col("entity_name").alias("b_name"),
                       F.col("rssdhcr").alias("b_rssdhcr")),
          "o_cert", "left")
    .select(
        "company",
        F.when(F.col("o_rssdhcr").isNotNull(), "holding").when(F.col("o_cert").isNotNull(), "bank").alias("entity_level"),
        F.coalesce("h_name", "b_name").alias("entity_name"),
        F.coalesce("o_rssdhcr", "b_rssdhcr").alias("rssdhcr"),
        F.coalesce("o_cert", "h_cert").alias("lead_cert"),
        F.lit(1.0).alias("match_score"),
        F.lit("manual_override").alias("match_method"),
        F.col("o_type").alias("override_type"),
    )
)

matched = (
    override_rows
    .unionByName(exact, allowMissingColumns=True)
    .unionByName(fuzzy_accepted, allowMissingColumns=True)
    .withColumn("prio", F.when(F.col("match_method") == "manual_override", 0)
                         .when(F.col("match_method") == "exact_normalized", 1).otherwise(2))
    .withColumn("rn", F.row_number().over(Window.partitionBy("company").orderBy("prio")))
    .where("rn = 1").drop("prio", "rn")
)

result = (
    companies.join(matched, "company", "left")
    .withColumn("match_method", F.coalesce("match_method", F.lit("unmatched")))
    .withColumn("institution_type",
        F.coalesce(
            F.col("override_type"),
            F.when(F.col("entity_level").isNotNull(), F.lit("bank")),
            classify_non_bank(F.col("norm_company")),
        ))
    .select(
        "company", "norm_company", "complaint_count", "institution_type", "match_method",
        "match_score", "entity_level", F.col("entity_name").alias("matched_institution_name"),
        "rssdhcr", "lead_cert", F.current_timestamp().alias("matched_at"),
    )
)

result.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(table(catalog, "silver", "company_institution_map"))
review.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(table(catalog, "silver", "company_institution_review"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Match report
# MAGIC Share of companies and of complaints by match method and institution type. Most complaint
# MAGIC *volume* is expected to be non-bank (the credit bureaus alone are a large share).

# COMMAND ----------

summary = (
    spark.table(table(catalog, "silver", "company_institution_map"))
    .groupBy("institution_type", "match_method")
    .agg(F.count("*").alias("companies"), F.sum("complaint_count").alias("complaints"))
    .withColumn("pct_of_complaints", F.round(100 * F.col("complaints") / F.sum("complaints").over(Window.partitionBy()), 2))
    .orderBy(F.desc("complaints"))
)
display(summary)

# COMMAND ----------

# Biggest unmatched companies: the best candidates for manual overrides.
display(
    spark.table(table(catalog, "silver", "company_institution_map"))
    .where("match_method = 'unmatched' AND institution_type = 'other_nonbank'")
    .orderBy(F.desc("complaint_count")).limit(50)
)
