"""
Shared helpers for the CFPB complaints notebooks (plain module, imported by notebooks
in the same Git folder). Spark Column expressions only, no Python UDFs.
"""
import re

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

DEFAULT_CATALOG = "cfpb"
DEFAULT_LANDING_ROOT = "/Volumes/cfpb/bronze/landing"

# Canonical column names, in the order they appear in the CFPB bulk CSV.
CANONICAL_COLUMNS = [
    "date_received", "product", "sub_product", "issue", "sub_issue",
    "narrative", "company_public_response", "company", "state", "zip_code",
    "tags", "consumer_consent_provided", "submitted_via", "date_sent_to_company",
    "company_response", "timely_response", "consumer_disputed", "complaint_id",
]

# Header spellings seen in the bulk CSV and the API export, after snake-casing.
HEADER_ALIASES = {
    "consumer_complaint_narrative": "narrative",
    "complaint_what_happened": "narrative",
    "company_response_to_consumer": "company_response",
    "timely": "timely_response",
    "timely_response_": "timely_response",
    "consumer_consent_provided_": "consumer_consent_provided",
    "consumer_disputed_": "consumer_disputed",
    "zip": "zip_code",
    "sub_product_": "sub_product",
}


def snake(header: str) -> str:
    """'Consumer consent provided?' -> 'consumer_consent_provided'; 'Sub-product' -> 'sub_product'."""
    s = re.sub(r"[^0-9a-zA-Z]+", "_", header.strip().lower()).strip("_")
    return HEADER_ALIASES.get(s, s)


def read_complaints_csv(spark, path: str) -> DataFrame:
    """
    Read a CFPB complaints CSV (bulk file or API export) with every value as a string.
    Narratives contain quotes, commas and line breaks, hence multiLine + escape.
    """
    raw = (spark.read
           .option("header", "true")
           .option("multiLine", "true")
           .option("escape", '"')
           .option("quote", '"')
           .option("mode", "PERMISSIVE")
           .option("inferSchema", "false")
           .csv(path))
    renamed = raw.toDF(*[snake(c) for c in raw.columns])
    missing = [c for c in ("complaint_id", "date_received", "company") if c not in renamed.columns]
    if missing:
        raise ValueError(f"{path}: expected columns not found: {missing}. Got: {renamed.columns}")
    for c in CANONICAL_COLUMNS:
        if c not in renamed.columns:
            renamed = renamed.withColumn(c, F.lit(None).cast("string"))
    extras = [c for c in renamed.columns if c not in CANONICAL_COLUMNS]
    return renamed.select(*CANONICAL_COLUMNS, *extras).withColumn("_source_file", F.col("_metadata.file_path"))


def blank_to_null(c: Column) -> Column:
    t = F.trim(c)
    return F.when((t == "") | t.isin("N/A", "None", "null"), F.lit(None)).otherwise(t)


def parse_date(col_name: str) -> Column:
    c = F.trim(F.col(col_name))
    fmts = ("yyyy-MM-dd", "yyyy-MM-dd'T'HH:mm:ss", "M/d/yyyy", "MM/dd/yyyy", "M/d/yy", "MM/dd/yy")
    ts = F.coalesce(*[F.try_to_timestamp(F.substring(c, 1, 19) if "T" in f else c, F.lit(f)) for f in fmts])
    return F.to_date(ts)


def yes_no(col_name: str) -> Column:
    v = F.upper(F.trim(F.col(col_name)))
    return F.when(v.isin("YES", "Y", "TRUE"), F.lit(True)).when(v.isin("NO", "N", "FALSE"), F.lit(False))


def zip5(col_name: str) -> Column:
    """5-digit ZIP when published in full; null when masked (e.g. '371XX') or missing."""
    z = F.upper(F.trim(F.col(col_name)))
    z = F.when(z.rlike(r"^\d{4}$"), F.concat(F.lit("0"), z)).otherwise(z)   # leading zero lost upstream
    z = F.when(z.rlike(r"^\d{5}-\d{4}$"), F.substring(z, 1, 5)).otherwise(z)
    return F.when(z.rlike(r"^\d{5}$"), z)


def zip3(col_name: str) -> Column:
    """3-digit ZIP prefix, available for full and masked ZIPs."""
    z = F.upper(F.trim(F.col(col_name)))
    z = F.when(z.rlike(r"^\d{4}$"), F.concat(F.lit("0"), z)).otherwise(z)
    return F.when(z.rlike(r"^\d{3}"), F.substring(z, 1, 3))


def zip_precision(col_name: str) -> Column:
    z = F.upper(F.trim(F.col(col_name)))
    return (F.when(z.rlike(r"^\d{4,5}(-\d{4})?$"), F.lit("zip5"))
             .when(z.rlike(r"^\d{3}XX$"), F.lit("zip3_masked"))
             .otherwise(F.lit("none")))


# Matches CFPB category wording such as "Fraud or scam", "Transaction was not authorized",
# "Unauthorized transactions or other transaction problem", "Identity theft", "Lost or stolen check",
# "Card was charged for something you did not purchase with the card".
FRAUD_PATTERN = (r"(?i)\b(fraud\w*|scam\w*|identity theft|unauthori[sz]ed|not authorized|stolen|phishing|"
                 r"account takeover|did not purchase|didn.t authorize)\b")


def is_fraud_related(product: Column, sub_product: Column, issue: Column, sub_issue: Column) -> Column:
    """Flag from the structured categories (narratives are excluded so the flag works for every complaint)."""
    text = F.concat_ws(" | ", product, sub_product, issue, sub_issue)
    return text.rlike(FRAUD_PATTERN)


BUSINESS_COLUMNS = [
    "date_received", "product", "sub_product", "issue", "sub_issue", "narrative",
    "company_public_response", "company", "state", "zip_code", "tags",
    "consumer_consent_provided", "submitted_via", "date_sent_to_company",
    "company_response", "timely_response", "consumer_disputed",
]


def record_hash(cols=BUSINESS_COLUMNS) -> Column:
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in cols]), 256)
