# Databricks notebook source
# MAGIC %md
# MAGIC # 02_dim_date — Dynamic Date Dimension
# MAGIC
# MAGIC Built with Spark SQL **interval explosion**: `sequence(start, end, interval 1 day)`
# MAGIC generates the date spine in one shot, `explode` turns the array into rows.
# MAGIC No loops, no Python date arithmetic, no external seed file.
# MAGIC
# MAGIC The column that matters most downstream is **`month_start_date`**. Atlon's gold
# MAGIC fact is aggregated monthly, so that is the grain SportsBar's daily orders must
# MAGIC roll up to before the `MERGE INTO` in Module 3.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

dbutils.widgets.text("start_date", DATE_DIM_START, "01 - Start date (yyyy-MM-dd)")
dbutils.widgets.text("end_date", DATE_DIM_END, "02 - End date (yyyy-MM-dd)")
dbutils.widgets.text("fiscal_start_month", str(FISCAL_YEAR_START_MONTH), "03 - Fiscal year start month")
dbutils.widgets.dropdown("rebuild", "true", ["true", "false"], "04 - Full rebuild")

start_date = dbutils.widgets.get("start_date")
end_date = dbutils.widgets.get("end_date")
fiscal_start_month = int(dbutils.widgets.get("fiscal_start_month"))
rebuild = dbutils.widgets.get("rebuild") == "true"

if not 1 <= fiscal_start_month <= 12:
    raise ValueError(f"fiscal_start_month must be 1-12, got {fiscal_start_month}")

TARGET = fqn(GOLD, "dim_date")
print(f"building {TARGET}  {start_date} -> {end_date}  (FY starts month {fiscal_start_month})")

# COMMAND ----------

# MAGIC %md ## The spine
# MAGIC `sequence()` + `explode()` — one row per calendar day, generated in the engine.

# COMMAND ----------

spine_sql = f"""
SELECT explode(
         sequence(DATE'{start_date}', DATE'{end_date}', INTERVAL 1 DAY)
       ) AS full_date
"""
display(spark.sql(spine_sql + " LIMIT 5"))
print("days generated:", spark.sql(spine_sql).count())

# COMMAND ----------

# MAGIC %md ## Attribute derivation
# MAGIC
# MAGIC Fiscal logic for a year starting in month `M`:
# MAGIC - `fiscal_year   = calendar_year + 1` when `month >= M` (Sep-2024 belongs to FY2025)
# MAGIC - `fiscal_month  = ((month - M + 12) % 12) + 1`
# MAGIC - `fiscal_quarter = ceil(fiscal_month / 3)`

# COMMAND ----------

dim_date_sql = f"""
WITH spine AS (
  SELECT explode(
           sequence(DATE'{start_date}', DATE'{end_date}', INTERVAL 1 DAY)
         ) AS full_date
),
derived AS (
  SELECT
      full_date,
      YEAR(full_date)                                          AS calendar_year,
      MONTH(full_date)                                         AS calendar_month,
      ((MONTH(full_date) - {fiscal_start_month} + 12) % 12) + 1 AS fiscal_month
  FROM spine
)
SELECT
    /* ---- keys ------------------------------------------------------- */
    CAST(DATE_FORMAT(full_date, 'yyyyMMdd') AS INT)        AS date_key,
    full_date                                              AS date,
    TRUNC(full_date, 'MM')                                 AS month_start_date,
    LAST_DAY(full_date)                                    AS month_end_date,

    /* ---- calendar --------------------------------------------------- */
    calendar_year                                          AS year,
    QUARTER(full_date)                                     AS quarter,
    CONCAT('Q', QUARTER(full_date))                        AS quarter_name,
    calendar_month                                         AS month,
    DATE_FORMAT(full_date, 'MMMM')                         AS month_name,
    DATE_FORMAT(full_date, 'MMM')                          AS month_short_name,
    DATE_FORMAT(full_date, 'yyyy-MM')                      AS year_month,
    DAY(full_date)                                         AS day_of_month,
    DAYOFYEAR(full_date)                                   AS day_of_year,
    DAYOFWEEK(full_date)                                   AS day_of_week,
    DATE_FORMAT(full_date, 'EEEE')                         AS day_name,
    WEEKOFYEAR(full_date)                                  AS week_of_year,

    /* ---- fiscal (configurable start month) --------------------------- */
    CASE WHEN calendar_month >= {fiscal_start_month}
         THEN calendar_year + 1 ELSE calendar_year END     AS fiscal_year,
    fiscal_month,
    CAST(CEIL(fiscal_month / 3) AS INT)                    AS fiscal_quarter,
    CONCAT('FY', CASE WHEN calendar_month >= {fiscal_start_month}
                      THEN calendar_year + 1 ELSE calendar_year END)
                                                           AS fiscal_year_name,

    /* ---- flags ------------------------------------------------------- */
    DAYOFWEEK(full_date) IN (1, 7)                         AS is_weekend,
    full_date = LAST_DAY(full_date)                        AS is_month_end,
    full_date = TRUNC(full_date, 'MM')                     AS is_month_start,

    /* ---- audit ------------------------------------------------------- */
    CURRENT_TIMESTAMP()                                    AS _ingest_time,
    'generated'                                            AS _source_system
FROM derived
"""

df_date = spark.sql(dim_date_sql)
display(df_date.orderBy("date").limit(10))

# COMMAND ----------

# MAGIC %md ## Persist

# COMMAND ----------

if rebuild:
    (df_date.write
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .format("delta")
        .saveAsTable(TARGET))
else:
    print(f"rebuild=false — leaving {TARGET} untouched")

spark.sql(f"""
    ALTER TABLE {TARGET} SET TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true',
        'comment' = 'Conformed date dimension. Join monthly facts on month_start_date.'
    )
""")

# COMMAND ----------

# MAGIC %md ## Data quality gates
# MAGIC Fail the task loudly rather than let a broken calendar poison every fact join.

# COMMAND ----------

from pyspark.sql import functions as F

checks = spark.table(TARGET).agg(
    F.count("*").alias("row_count"),
    F.countDistinct("date_key").alias("distinct_keys"),
    F.sum(F.col("date_key").isNull().cast("int")).alias("null_keys"),
    F.min("date").alias("min_date"),
    F.max("date").alias("max_date"),
).collect()[0]

expected = spark.sql(
    f"SELECT DATEDIFF(DATE'{end_date}', DATE'{start_date}') + 1 AS d"
).collect()[0]["d"]

assert checks["row_count"] == expected, f"expected {expected} rows, got {checks['row_count']}"
assert checks["distinct_keys"] == checks["row_count"], "date_key is not unique"
assert checks["null_keys"] == 0, "null date_key found"
assert str(checks["min_date"]) == start_date, f"min_date drift: {checks['min_date']}"

print(f"PASS  {checks['row_count']:,} rows  {checks['min_date']} -> {checks['max_date']}")

# COMMAND ----------

# MAGIC %md ## Sanity check: fiscal boundary
# MAGIC With a September fiscal start, 2024-08-31 must be FY2024 and 2024-09-01 must be FY2025.

# COMMAND ----------

display(spark.sql(f"""
    SELECT date, month, fiscal_year, fiscal_month, fiscal_quarter, month_start_date
    FROM {TARGET}
    WHERE date BETWEEN DATE'2024-08-30' AND DATE'2024-09-02'
    ORDER BY date
"""))

# COMMAND ----------

dbutils.notebook.exit(f"dim_date OK: {checks['row_count']} rows")
