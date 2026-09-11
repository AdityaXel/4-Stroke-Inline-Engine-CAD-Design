# Databricks notebook source
# MAGIC %md
# MAGIC # 03_external_location — Wire S3 into Unity Catalog
# MAGIC
# MAGIC **Run this only when `STORAGE_MODE = "s3"`.**
# MAGIC
# MAGIC Requires metastore-admin rights (`CREATE STORAGE CREDENTIAL`). Databricks
# MAGIC Free Edition does **not** grant these — its metastore is Databricks-managed and
# MAGIC has no AWS account of yours attached. Stay on `STORAGE_MODE = "volume"` there;
# MAGIC every downstream notebook is path-agnostic and behaves identically.
# MAGIC
# MAGIC Prereqs completed in AWS (see `infra/aws/`):
# MAGIC 1. Bucket `fmcg-sportsbar-datalake` with `landing/ processed/ archive/ quarantine/`
# MAGIC 2. IAM policy from `s3_bucket_policy.json`
# MAGIC 3. IAM role `databricks-fmcg-s3-access` with `trust_policy.json`

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("iam_role_arn", "arn:aws:iam::<YOUR_AWS_ACCOUNT_ID>:role/databricks-fmcg-s3-access", "IAM Role ARN")
IAM_ROLE_ARN = dbutils.widgets.get("iam_role_arn")

CREDENTIAL_NAME = "fmcg_s3_credential"
LOCATION_NAME = "fmcg_sportsbar_datalake"

if STORAGE_MODE != "s3":
    dbutils.notebook.exit("STORAGE_MODE != 's3' — skipping external location setup")

# COMMAND ----------

# MAGIC %md ## 1. Storage credential (wraps the IAM role)

# COMMAND ----------

spark.sql(f"""
CREATE STORAGE CREDENTIAL IF NOT EXISTS {CREDENTIAL_NAME}
WITH IAM ROLE '{IAM_ROLE_ARN}'
COMMENT 'Assumed by Unity Catalog to reach the SportsBar raw bucket'
""")
display(spark.sql(f"DESCRIBE STORAGE CREDENTIAL {CREDENTIAL_NAME}"))

# COMMAND ----------

# MAGIC %md ## 2. External location (binds credential -> S3 prefix)

# COMMAND ----------

spark.sql(f"""
CREATE EXTERNAL LOCATION IF NOT EXISTS {LOCATION_NAME}
URL '{S3_BUCKET}/'
WITH (STORAGE CREDENTIAL {CREDENTIAL_NAME})
COMMENT 'SportsBar raw landing zone'
""")

# COMMAND ----------

# MAGIC %md ## 3. Grants
# MAGIC Replace the principal with your own group. `READ FILES` is enough for Bronze
# MAGIC ingestion; `WRITE FILES` is required because Module 3 moves files landing -> processed.

# COMMAND ----------

PRINCIPAL = "account users"   # tighten to a real group in a shared workspace

spark.sql(f"GRANT READ FILES  ON EXTERNAL LOCATION {LOCATION_NAME} TO `{PRINCIPAL}`")
spark.sql(f"GRANT WRITE FILES ON EXTERNAL LOCATION {LOCATION_NAME} TO `{PRINCIPAL}`")
display(spark.sql(f"SHOW GRANTS ON EXTERNAL LOCATION {LOCATION_NAME}"))

# COMMAND ----------

# MAGIC %md ## 4. Round-trip test
# MAGIC Proves read **and** write, since `dbutils.fs.mv` in Module 3 needs both.

# COMMAND ----------

probe = f"{zone_path('landing')}/_connectivity_probe.txt"
dbutils.fs.put(probe, "ok", overwrite=True)
assert dbutils.fs.head(probe).strip() == "ok", "read-back failed"
dbutils.fs.rm(probe)

display(dbutils.fs.ls(S3_BUCKET + "/"))
print("S3 external location verified (read + write + delete)")
