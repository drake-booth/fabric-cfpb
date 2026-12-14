# Databricks notebook source
# MAGIC %md
# MAGIC # CFPB complaints silver: `silver.complaints`
# MAGIC One typed row per complaint, kept current with a MERGE on `complaint_id`.
# MAGIC
# MAGIC - New complaints are inserted.
# MAGIC - Complaints whose content changed (company response arrived, narrative published, timeliness set, ...)
# MAGIC   are updated, and the change is recorded in **`silver.complaint_changes`**.
# MAGIC - In **full** mode, complaints that are no longer in the public database are flagged `is_removed`
# MAGIC   (kept, not deleted), with a safety check so a truncated file can't flag millions of rows.

# COMMAND ----------

dbutils.widgets.text("mode", "incremental")
dbutils.widgets.text("run_date", "")
dbutils.widgets.text("catalog", "cfpb")
dbutils.widgets.text("removal_safety_ratio", "0.95")

from datetime import date
mode = dbutils.widgets.get("mode").strip().lower()
run_date = dbutils.widgets.get("run_date") or date.today().isoformat()
catalog = dbutils.widgets.get("catalog")
removal_safety_ratio = float(dbutils.widgets.get("removal_safety_ratio"))

# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable
from cfpb_lib import (blank_to_null, parse_date, yes_no, zip5, zip3, zip_precision,
                      is_fraud_related, record_hash)

bronze = f"{catalog}.bronze.complaints_raw"
silver = f"{catalog}.silver.complaints"
changes_tbl = f"{catalog}.silver.complaint_changes"

raw = spark.table(bronze).where((F.col("_mode") == mode) & (F.col("_run_date") == run_date))
if raw.limit(1).count() == 0:
    dbutils.notebook.exit(f"skipped: no bronze rows for {mode} {run_date}")

# COMMAND ----------

text_cols = ["product", "sub_product", "issue", "sub_issue", "narrative", "company_public_response",
             "company", "state", "zip_code", "tags", "consumer_consent_provided", "submitted_via", "company_response"]
cleaned = raw.select(
    F.expr("try_cast(complaint_id AS bigint)").alias("complaint_id"),
    *[blank_to_null(F.col(c)).alias(c) for c in text_cols],
    "date_received", "date_sent_to_company", "timely_response", "consumer_disputed",
)

typed = (
    cleaned
    .withColumn("date_received", parse_date("date_received"))
    .withColumn("date_sent_to_company", parse_date("date_sent_to_company"))
    .withColumn("state", F.upper("state"))
    .withColumn("timely_response", yes_no("timely_response"))
    .withColumn("consumer_disputed", yes_no("consumer_disputed"))
    .withColumn("zip5", zip5("zip_code"))
    .withColumn("zip3", zip3("zip_code"))
    .withColumn("zip_precision", zip_precision("zip_code"))
    .withColumn("has_narrative", F.col("narrative").isNotNull())
    .withColumn("is_older_american", F.coalesce(F.col("tags").contains("Older American"), F.lit(False)))
    .withColumn("is_servicemember", F.coalesce(F.col("tags").contains("Servicemember"), F.lit(False)))
    .withColumn("days_to_company", F.datediff("date_sent_to_company", "date_received"))
    .withColumn("is_fraud_related", is_fraud_related(F.col("product"), F.col("sub_product"), F.col("issue"), F.col("sub_issue")))
    .where(F.col("complaint_id").isNotNull())
    .withColumn("record_hash", record_hash())
    # Same complaint twice in one file: keep one deterministically.
    .withColumn("_rn", F.row_number().over(Window.partitionBy("complaint_id").orderBy(F.desc("record_hash"))))
    .where("_rn = 1").drop("_rn")
)

bad_dates = typed.where(F.col("date_received").isNull()).count()
if bad_dates:
    print(f"WARNING: {bad_dates} complaints with an unparseable date_received")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Change log (before the merge, so we can compare old vs new)

# COMMAND ----------

tracked = ["company_response", "timely_response", "has_narrative", "company_public_response",
           "consumer_disputed", "product", "issue", "sub_issue", "company", "state", "zip_code"]

if spark.catalog.tableExists(silver):
    current = spark.table(silver).select("complaint_id", "record_hash", *[F.col(c).alias(f"prev_{c}") for c in tracked])
    changed = (typed.alias("n").join(current.alias("o"), "complaint_id")
               .where(F.col("n.record_hash") != F.col("o.record_hash")))
    changed_cols = F.filter(
        F.array(*[F.when(~F.col(f"n.{c}").eqNullSafe(F.col(f"o.prev_{c}")), F.lit(c)) for c in tracked]),
        lambda x: x.isNotNull())
    change_rows = changed.select(
        "complaint_id",
        F.lit(run_date).cast("date").alias("detected_run_date"),
        F.lit(mode).alias("detected_mode"),
        changed_cols.alias("changed_columns"),
        F.col("o.prev_company_response").alias("prev_company_response"),
        F.col("n.company_response").alias("new_company_response"),
        F.col("o.prev_timely_response").alias("prev_timely_response"),
        F.col("n.timely_response").alias("new_timely_response"),
        F.col("o.prev_has_narrative").alias("prev_has_narrative"),
        F.col("n.has_narrative").alias("new_has_narrative"),
    )
    n_changed = change_rows.count()
    if n_changed:
        w = change_rows.write.format("delta")
        if spark.catalog.tableExists(changes_tbl):
            w.mode("overwrite").option("replaceWhere",
                f"detected_mode = '{mode}' AND detected_run_date = DATE'{run_date}'").saveAsTable(changes_tbl)
        else:
            w.mode("append").saveAsTable(changes_tbl)
    print(f"{n_changed} existing complaints changed in this load")
else:
    n_changed = 0

# COMMAND ----------

# MAGIC %md
# MAGIC ## Merge into silver

# COMMAND ----------

payload_cols = [c for c in typed.columns if c != "complaint_id"]
n_incoming = typed.count()

if not spark.catalog.tableExists(silver):
    (typed
        .withColumn("first_seen_run_date", F.lit(run_date).cast("date"))
        .withColumn("last_changed_run_date", F.lit(run_date).cast("date"))
        .withColumn("change_count", F.lit(0))
        .withColumn("is_removed", F.lit(False))
        .withColumn("removed_detected_date", F.lit(None).cast("date"))
        .withColumn("updated_at", F.current_timestamp())
        .write.format("delta").saveAsTable(silver))
    try:
        spark.sql(f"ALTER TABLE {silver} CLUSTER BY (company, date_received)")
    except Exception as e:   # liquid clustering is a Databricks feature; harmless to skip elsewhere
        print(f"(clustering not applied: {type(e).__name__})")
    print(f"created {silver} with {n_incoming} complaints")
else:
    update_set = {c: f"s.{c}" for c in payload_cols}
    update_set.update({
        "change_count": "t.change_count + CASE WHEN t.record_hash <> s.record_hash THEN 1 ELSE 0 END",
        "last_changed_run_date": f"CASE WHEN t.record_hash <> s.record_hash THEN DATE'{run_date}' ELSE t.last_changed_run_date END",
        "is_removed": "false",
        "removed_detected_date": "CAST(NULL AS DATE)",
        "updated_at": "current_timestamp()",
    })
    insert_vals = {c: f"s.{c}" for c in ["complaint_id", *payload_cols]}
    insert_vals.update({
        "first_seen_run_date": f"DATE'{run_date}'",
        "last_changed_run_date": f"DATE'{run_date}'",
        "change_count": "0",
        "is_removed": "false",
        "removed_detected_date": "CAST(NULL AS DATE)",
        "updated_at": "current_timestamp()",
    })
    (DeltaTable.forName(spark, silver).alias("t")
        .merge(typed.alias("s"), "t.complaint_id = s.complaint_id")
        .whenMatchedUpdate(condition="t.record_hash <> s.record_hash OR t.is_removed", set=update_set)
        .whenNotMatchedInsert(values=insert_vals)
        .execute())
    print(f"merged {n_incoming} complaints ({n_changed} changed)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Full mode only: flag complaints that left the public database

# COMMAND ----------

if mode == "full":
    active = spark.table(silver).where("NOT is_removed")
    n_active = active.count()
    if n_incoming < removal_safety_ratio * n_active:
        print(f"SKIPPED removal check: snapshot has {n_incoming} complaints vs {n_active} active in silver "
              f"(< {removal_safety_ratio:.0%}). The file may be truncated; check it before trusting removals.")
    else:
        gone = active.select("complaint_id").join(typed.select("complaint_id"), "complaint_id", "left_anti")
        n_gone = gone.count()
        if n_gone:
            (DeltaTable.forName(spark, silver).alias("t")
                .merge(gone.alias("s"), "t.complaint_id = s.complaint_id")
                .whenMatchedUpdate(set={"is_removed": "true",
                                        "removed_detected_date": f"DATE'{run_date}'",
                                        "updated_at": "current_timestamp()"})
                .execute())
        print(f"{n_gone} complaints no longer in the public database flagged is_removed")

# COMMAND ----------

display(
    spark.table(silver)
    .groupBy(F.year("date_received").alias("year"))
    .agg(F.count("*").alias("complaints"),
         F.sum(F.col("is_fraud_related").cast("int")).alias("fraud_related"),
         F.sum(F.col("has_narrative").cast("int")).alias("with_narrative"),
         F.sum(F.col("is_removed").cast("int")).alias("removed"))
    .orderBy(F.desc("year"))
)
