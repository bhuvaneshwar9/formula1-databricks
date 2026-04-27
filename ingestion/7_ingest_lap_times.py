# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Ingest lap_times  (Bronze Layer — INCREMENTAL)
# =============================================================================
# Source : /mnt/formula1dl/raw/{file_date}/lap_times/  (folder of CSVs)
#          Files are split by decade, e.g. lap_times_split_1.csv … _9.csv
# Target : f1_bronze.lap_times  (Delta Lake, partitioned by race_id)
# Load   : Incremental — overwrite_partition replaces only affected race_ids
# =============================================================================

# COMMAND ----------

dbutils.widgets.text("p_data_source", "")
dbutils.widgets.text("p_file_date",   "2021-03-21")

v_data_source = dbutils.widgets.get("p_data_source")
v_file_date   = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# %run ../utils/common_functions

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, lit
from pyspark.sql.types     import (
    StructType, StructField,
    IntegerType, StringType,
)

# COMMAND ----------

# ── Schema ─────────────────────────────────────────────────────────────────────
lap_times_schema = StructType([
    StructField("raceId",       IntegerType(), nullable=False),
    StructField("driverId",     IntegerType(), nullable=True),
    StructField("lap",          IntegerType(), nullable=True),
    StructField("position",     IntegerType(), nullable=True),
    StructField("time",         StringType(),  nullable=True),   # "1:32.145"
    StructField("milliseconds", IntegerType(), nullable=True),
])

# COMMAND ----------

# ── Read entire folder — Spark unions all matching CSVs automatically ──────────
raw_folder = f"/mnt/formula1dl/raw/{v_file_date}/lap_times"

lap_times_df = (
    spark.read
         .schema(lap_times_schema)
         .option("header", "false")   # Ergast lap_times CSVs have no header row
         .csv(raw_folder)
)

print(f"[READ] lap_times folder '{raw_folder}' — {lap_times_df.count()} rows")

# COMMAND ----------

# ── Rename & audit ─────────────────────────────────────────────────────────────
lap_times_final_df = (
    lap_times_df
        .withColumnRenamed("raceId",   "race_id")
        .withColumnRenamed("driverId", "driver_id")
        .withColumn("data_source",    lit(v_data_source))
        .withColumn("file_date",      lit(v_file_date))
        .withColumn("ingestion_date", current_timestamp())
)

# COMMAND ----------

# ── Incremental write ──────────────────────────────────────────────────────────
overwrite_partition(lap_times_final_df, "f1_bronze", "lap_times", "race_id")

print(f"[WRITE] f1_bronze.lap_times (incremental, partitioned by race_id)")

# COMMAND ----------

# ── Validation ─────────────────────────────────────────────────────────────────
display(spark.sql("""
    SELECT race_id,
           COUNT(*)              AS total_laps,
           COUNT(DISTINCT driver_id) AS unique_drivers,
           MIN(milliseconds)     AS fastest_ms,
           MAX(milliseconds)     AS slowest_ms
    FROM f1_bronze.lap_times
    GROUP BY race_id
    ORDER BY race_id DESC
    LIMIT 10
"""))

# COMMAND ----------

dbutils.notebook.exit("Success")
