"""
Shared helpers for the FDIC notebooks.

This is a plain Python module (not a notebook). Notebooks in the same Git folder
import it with `from fdic_lib import ...` because Databricks puts the notebook's
directory on sys.path.

Everything here is written as Spark Column expressions (no Python UDFs), so it
runs on serverless compute and stays fast.
"""
import json
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Paths and table names
# ---------------------------------------------------------------------------
DEFAULT_CATALOG = "cfpb"
DEFAULT_LANDING_ROOT = "/Volumes/cfpb/bronze/landing"
CONFIG_RELATIVE_PATH = "_config/fdic_sources.json"


def table(catalog: str, layer: str, name: str) -> str:
    return f"{catalog}.{layer}.{name}"


def load_config(landing_root: str, frequency: str = "all") -> list:
    """Read the same endpoint config ADF uses, filtered by frequency."""
    with open(f"{landing_root}/{CONFIG_RELATIVE_PATH}") as fh:
        config = json.load(fh)
    if frequency in (None, "", "all"):
        return config
    return [c for c in config if c["frequency"] == frequency]


# ---------------------------------------------------------------------------
# Reading FDIC API responses
# ---------------------------------------------------------------------------
def read_fdic_response(spark, path: str) -> DataFrame:
    """
    Read the files ADF landed for one endpoint/run.

    ADF writes one JSON object per page (setOfObjects). Each page looks like:
        {"meta": {"total": N, ...}, "data": [{"data": {...record...}, "score": 0}, ...], "totals": {...}}

    Returns one row per record with every field cast to string (bronze keeps raw
    values; typing happens in silver), plus `_api_total` (meta.total) so the
    caller can check that every page arrived.
    """
    raw = spark.read.option("multiLine", "false").json(path)
    if "data" not in raw.columns:
        # Fall back in case the sink wrote a single pretty-printed document.
        raw = spark.read.option("multiLine", "true").json(path)
    if "data" not in raw.columns:
        raise ValueError(f"No 'data' array found in {path}. Columns: {raw.columns}")

    api_total = F.col("meta.total") if "meta" in raw.columns else F.lit(None)
    pages = raw.select(
        F.explode_outer("data").alias("rec"),
        api_total.cast("long").alias("_api_total"),
        F.col("_metadata.file_path").alias("_source_file"),
    ).where(F.col("rec").isNotNull())

    # Records are usually wrapped as {"data": {...}, "score": n}; unwrap if so.
    rec_fields = pages.schema["rec"].dataType.fieldNames()
    inner = "rec.data" if "data" in rec_fields else "rec"
    records = pages.select(f"{inner}.*", "_api_total", "_source_file")

    return records.select(
        *[F.col(f"`{c}`").cast("string").alias(c) for c in records.columns if not c.startswith("_")],
        "_api_total",
        "_source_file",
    )


# ---------------------------------------------------------------------------
# Typing helpers (null-safe under ANSI mode)
# ---------------------------------------------------------------------------
def try_cast(col_name: str, sql_type: str) -> Column:
    return F.expr(f"try_cast(`{col_name}` AS {sql_type})")


def parse_date(col_name: str) -> Column:
    """FDIC mixes date formats across endpoints: MM/dd/yyyy, yyyyMMdd, yyyy-MM-dd."""
    c = F.trim(F.col(col_name))
    candidates = [
        F.try_to_timestamp(c, F.lit(fmt))
        for fmt in ("M/d/yyyy", "MM/dd/yyyy", "yyyyMMdd", "yyyy-MM-dd", "M/d/yy")
    ]
    return F.to_date(F.coalesce(*candidates))


def thousands_to_usd(col_name: str) -> Column:
    """FDIC financial amounts (ASSET, DEP, NETINC, ...) are reported in $ thousands."""
    return try_cast(col_name, "double") * F.lit(1000.0)


# ---------------------------------------------------------------------------
# Company-name normalization and matching
# ---------------------------------------------------------------------------
# Legal and filler words that differ between CFPB company names and FDIC names
# but carry no identity. Applied identically to both sides.
NOISE_TOKENS = [
    "THE", "AND", "INC", "INCORPORATED", "CORP", "CORPORATION", "CO", "COMPANY",
    "LLC", "LLP", "LP", "LTD", "LIMITED", "PLC", "NA", "FSB", "SSB", "DBA",
    "HOLDINGS", "HOLDING", "GROUP", "NATIONAL ASSOCIATION",
]
_NOISE_REGEX = r"\b(" + "|".join(sorted(NOISE_TOKENS, key=len, reverse=True)) + r")\b"


def normalize_name(col: Column) -> Column:
    """
    'JPMORGAN CHASE & CO.'                 -> 'JPMORGAN CHASE'
    'U.S. BANCORP'                         -> 'US BANCORP'
    'Wells Fargo Bank, National Association' -> 'WELLS FARGO BANK'
    """
    c = F.upper(F.coalesce(col, F.lit("")))
    c = F.regexp_replace(c, r"[.'’]", "")          # U.S. -> US, N.A. -> NA
    c = F.regexp_replace(c, r"[^A-Z0-9]+", " ")      # punctuation and & -> space
    c = F.regexp_replace(c, r"\s+", " ")
    c = F.regexp_replace(c, _NOISE_REGEX, " ")
    c = F.trim(F.regexp_replace(c, r"\s+", " "))
    return c


def name_tokens(col: Column) -> Column:
    return F.array_distinct(F.split(col, " "))


def _lev_ratio(a: Column, b: Column) -> Column:
    max_len = F.greatest(F.length(a), F.length(b), F.lit(1))
    return F.lit(1.0) - F.levenshtein(a, b) / max_len


def similarity(left_norm: Column, right_norm: Column) -> Column:
    """
    0..1 score = 0.8 * edit-distance ratio + 0.2 * token overlap.

    - The edit-distance ratio is taken on the names as-is and on their words sorted
      alphabetically (whichever is higher), so typos ("CAPITOL" vs "CAPITAL") and
      reordered words ("CHASE JPMORGAN") both score well.
    - Token overlap (Jaccard) rewards sharing whole words, so names that are close in
      spelling but share few words are pulled down.
    """
    lt, rt = name_tokens(left_norm), name_tokens(right_norm)
    sorted_l = F.array_join(F.array_sort(lt), " ")
    sorted_r = F.array_join(F.array_sort(rt), " ")
    edit = F.greatest(_lev_ratio(left_norm, right_norm), _lev_ratio(sorted_l, sorted_r))
    union_size = F.size(F.array_union(lt, rt))
    jaccard = F.when(union_size > 0, F.size(F.array_intersect(lt, rt)) / union_size).otherwise(F.lit(0.0))
    return F.round(F.lit(0.8) * edit + F.lit(0.2) * jaccard, 4)


def classify_non_bank(norm_col: Column) -> Column:
    """Rough type for companies that don't match an FDIC bank."""
    rules = [
        (r"\b(EQUIFAX|EXPERIAN|TRANSUNION|TRANS UNION|INNOVIS|LEXISNEXIS|CHEXSYSTEMS|EARLY WARNING)\b", "credit_bureau_or_reporting"),
        (r"\bCREDIT UNION\b|\bFCU\b", "credit_union"),
        (r"\b(COLLECTION|COLLECTIONS|RECOVERY|RECOVERIES|RECEIVABLES|ASSET ACCEPTANCE|PORTFOLIO RECOVERY|ENCORE CAPITAL|MIDLAND CREDIT)\b", "debt_collector"),
        (r"\b(MORTGAGE|SERVICING|HOME LOANS|LOANCARE|MR COOPER|NATIONSTAR|ROCKET)\b", "mortgage_nonbank"),
        (r"\b(NAVIENT|NELNET|MOHELA|AIDVANTAGE|SALLIE MAE|EDFINANCIAL|STUDENT)\b", "student_loan_servicer"),
        (r"\b(PAYPAL|BLOCK|SQUARE|COINBASE|CASH APP|CHIME|VENMO|ZELLE|WESTERN UNION|MONEYGRAM|REMITLY|WISE)\b", "fintech_payments"),
    ]
    expr = F.lit("other_nonbank")
    for pattern, label in reversed(rules):
        expr = F.when(norm_col.rlike(pattern), F.lit(label)).otherwise(expr)
    return expr


def ensure_columns(df: DataFrame, cols: list) -> DataFrame:
    """Add any missing API fields as typed (string) nulls, so later casts give proper column
    types. An untyped NULL column can't be written to a Delta table."""
    for c in cols:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    return df


def union_all(dfs: list) -> DataFrame:
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
