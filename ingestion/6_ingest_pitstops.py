# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Ingest pit_stops.json  (Bronze Layer — INCREMENTAL)
# =============================================================================
# Source : /mnt/formula1dl/raw/{file_date}/pit_stops.json  (multi-line JSON)
# Target : f1_bronze.pit_stops  (Delta Lake, partitioned by race_id)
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
pit_stops_schema = StructType([
    StructField("raceId",       IntegerType(), nullable=False),
    StructField("driverId",     IntegerType(), nullable=True),
    StructField("stop",         IntegerType(), nullable=True),
    StructField("lap",          IntegerType(), nullable=True),
    StructField("time",         StringType(),  nullable=True),
    StructField("duration",     StringType(),  nullable=True),  # "24.565" or "1:05.123"
    StructField("milliseconds", IntegerType(), nullable=True),
])

# COMMAND ----------

# ── Read multi-line JSON ───────────────────────────────────────────────────────
raw_path = f"/mnt/formula1dl/raw/{v_file_date}/pit_stops.json"

pit_stops_df = (
    spark.read
         .schema(pit_stops_schema)
         .option("multiLine", True)
         .json(raw_path)
)

print(f"[READ] pit_stops.json — {pit_stops_df.count()} rows")
pit_stops_df.printSchema()

# COMMAND ----------

# ── Rename & add audit columns ─────────────────────────────────────────────────
pit_stops_final_df = (
    pit_stops_df
        .withColumnRenamed("raceId",   "race_id")
        .withColumnRenamed("driverId", "driver_id")
        .withColumn("data_source",    lit(v_data_source))
        .withColumn("file_date",      lit(v_file_date))
        .withColumn("ingestion_date", current_timestamp())
)

# COMMAND ----------

# ── Incremental write ──────────────────────────────────────────────────────────
overwrite_partition(pit_stops_final_df, "f1_bronze", "pit_stops", "race_id")

print(f"[WRITE] f1_bronze.pit_stops (incremental, partitioned by race_id)")

# COMMAND ----------

# ── Validation ─────────────────────────────────────────────────────────────────
display(spark.sql("""
    SELECT race_id,
           COUNT(*)       AS total_stops,
           COUNT(DISTINCT driver_id) AS drivers_with_stops
    FROM f1_bronze.pit_stops
    GROUP BY race_id
    ORDER BY race_id DESC
    LIMIT 10
"""))

# COMMAND ----------

dbutils.notebook.exit("Success")
