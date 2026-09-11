# Databricks notebook source
# MAGIC %md
# MAGIC # 01_catalog_setup — Catalog, Schemas, Volumes
# MAGIC
# MAGIC Idempotent. Safe to re-run as the first task of the Workflow DAG.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %md ## 1. Catalog
# MAGIC On Free Edition you may not have `CREATE CATALOG`. If this cell fails with
# MAGIC `PERMISSION_DENIED`, set `CATALOG = "workspace"` in `00_config` and skip to step 2 —
# MAGIC the schema layout carries the whole Medallion separation on its own.

# COMMAND ----------

spark.sql(f"""
CREATE CATALOG IF NOT EXISTS {CATALOG}
COMMENT 'FMCG merger analytics — Atlon (parent) + SportsBar (acquired)'
""")
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# MAGIC %md ## 2. Medallion schemas

# COMMAND ----------

SCHEMA_COMMENTS = {
    BRONZE: "Raw S3 landings, 1:1 with source files + audit metadata. Never edited in place.",
    SILVER: "Cleansed, deduplicated, conformed to the Atlon schema contract.",
    GOLD:   "Business-ready dimensions and monthly-grain facts merged with Atlon.",
}

for schema in SCHEMAS:
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}
        COMMENT '{SCHEMA_COMMENTS[schema]}'
    """)

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

# COMMAND ----------

# MAGIC %md ## 3. Landing volume (STORAGE_MODE = "volume")
# MAGIC A managed Volume gives you a real POSIX-style path that `dbutils.fs.mv` can
# MAGIC move files between — which is exactly what the Module 3 incremental job needs.

# COMMAND ----------

if STORAGE_MODE == "volume":
    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS {CATALOG}.{BRONZE}.{VOLUME_NAME}
        COMMENT 'SportsBar raw CSV drop zone — mirrors the s3://.../ prefix layout'
    """)
    for zone in ZONES:
        for dataset in DATASETS:
            dbutils.fs.mkdirs(zone_path(zone, dataset))
    print("volume zones ready:")
    for f in dbutils.fs.ls(zone_path("landing")):
        print("  ", f.path)
else:
    # STORAGE_MODE = "s3": the External Location must already exist (see 02_external_location).
    print("s3 mode — verifying external location is readable")
    display(dbutils.fs.ls(zone_path("landing")))

# COMMAND ----------

# MAGIC %md ## 4. Verify

# COMMAND ----------

assert spark.catalog.databaseExists(f"{CATALOG}.{GOLD}"), "gold schema missing"
print(f"context -> {set_context()}")
