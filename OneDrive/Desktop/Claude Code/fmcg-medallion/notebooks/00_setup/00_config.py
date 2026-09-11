# Databricks notebook source
# MAGIC %md
# MAGIC # 00_config — Single Source of Truth
# MAGIC
# MAGIC Every other notebook starts with `%run ../00_setup/00_config`.
# MAGIC Nothing downstream should hardcode a catalog, schema, or path.
# MAGIC
# MAGIC **STORAGE_MODE** is the escape hatch for Databricks Free Edition, which cannot
# MAGIC create Storage Credentials / External Locations against your own S3 bucket.
# MAGIC Set it to `"volume"` to run the identical pipeline against a Unity Catalog
# MAGIC managed Volume; flip to `"s3"` on any workspace where you own the metastore.

# COMMAND ----------

# ---------------------------------------------------------------- environment
ENV = "dev"                      # dev | prod  -> suffixes the catalog in prod-split setups
CATALOG = "fmcg"

BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"
SCHEMAS = [BRONZE, SILVER, GOLD]

# ------------------------------------------------------------------- storage
# "volume" -> /Volumes/<catalog>/bronze/landing/...   (Free Edition safe)
# "s3"     -> s3://<bucket>/landing/...               (needs External Location)
STORAGE_MODE = "volume"

S3_BUCKET = "s3://fmcg-sportsbar-datalake"
VOLUME_NAME = "raw"
VOLUME_ROOT = f"/Volumes/{CATALOG}/{BRONZE}/{VOLUME_NAME}"

_ROOT = S3_BUCKET if STORAGE_MODE == "s3" else VOLUME_ROOT

# Landing zone layout. Daily order files land in landing/orders/ and are physically
# relocated to processed/orders/ by the incremental job (Module 3).
ZONES = ("landing", "processed", "archive", "quarantine")


def zone_path(zone: str, dataset: str = "") -> str:
    """Resolve a storage path for the active STORAGE_MODE.

    zone_path("landing", "orders") -> /Volumes/fmcg/bronze/raw/landing/orders
    """
    if zone not in ZONES:
        raise ValueError(f"unknown zone {zone!r}; expected one of {ZONES}")
    base = f"{_ROOT}/{zone}"
    return f"{base}/{dataset}" if dataset else base


# ------------------------------------------------------------------- naming
def fqn(schema: str, table: str) -> str:
    """Fully-qualified Unity Catalog name."""
    return f"{CATALOG}.{schema}.{table}"


# Datasets flowing in from SportsBar's S3 dumps
DATASETS = ["customers", "products", "gross_price", "orders"]

# ------------------------------------------------------------------ calendar
# Atlon reports on a fiscal year starting in September (Sep-2024 => FY2025).
FISCAL_YEAR_START_MONTH = 9
DATE_DIM_START = "2020-01-01"
DATE_DIM_END = "2027-12-31"

# ------------------------------------------------------------------ contract
# Atlon's gold fact is aggregated to MONTH granularity. SportsBar arrives as
# daily events. This constant is the join key both sides must agree on.
FACT_GRAIN_COLUMN = "month_start_date"

# Source system tag written into every Bronze row for lineage after the merger.
SOURCE_SYSTEM = "sportsbar"

# --------------------------------------------------------------------- audit
AUDIT_COLUMNS = ["_ingest_time", "_file_name", "_source_system"]

# COMMAND ----------


def set_context():
    """Pin the session to the project catalog so bare table names resolve."""
    spark.sql(f"USE CATALOG {CATALOG}")
    return spark.sql("SELECT current_catalog() AS catalog").collect()[0]["catalog"]


print(f"catalog       : {CATALOG}")
print(f"storage mode  : {STORAGE_MODE}")
print(f"landing root  : {zone_path('landing')}")
print(f"fiscal start  : month {FISCAL_YEAR_START_MONTH}")
