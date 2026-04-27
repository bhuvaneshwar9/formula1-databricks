# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Ingest results.json  (Bronze Layer — INCREMENTAL)
# =============================================================================
# Source : /mnt/formula1dl/raw/{file_date}/results.json
# Target : f1_bronze.results  (Delta Lake, partitioned by race_id)
# Load   : Incremental — overwrite_partition replaces only affected race_ids
#
# Run with p_file_date widget set to the date folder of the raw file,
# e.g. "2021-03-28" for /mnt/formula1dl/raw/2021-03-28/results.json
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
    IntegerType, StringType, FloatType,
)

# COMMAND ----------

# ── Full schema definition ─────────────────────────────────────────────────────
results_schema = StructType([
    StructField("resultId",        IntegerType(), nullable=False),
    StructField("raceId",          IntegerType(), nullable=True),
    StructField("driverId",        IntegerType(), nullable=True),
    StructField("constructorId",   IntegerType(), nullable=True),
    StructField("number",          IntegerType(), nullable=True),
    StructField("grid",            IntegerType(), nullable=True),
    StructField("position",        IntegerType(), nullable=True),
    StructField("positionText",    StringType(),  nullable=True),
    StructField("positionOrder",   IntegerType(), nullable=True),
    StructField("points",          FloatType(),   nullable=True),
    StructField("laps",            IntegerType(), nullable=True),
    StructField("time",            StringType(),  nullable=True),
    StructField("milliseconds",    IntegerType(), nullable=True),
    StructField("fastestLap",      IntegerType(), nullable=True),
    StructField("rank",            IntegerType(), nullable=True),
    StructField("fastestLapTime",  StringType(),  nullable=True),
    StructField("fastestLapSpeed", FloatType(),   nullable=True),
    StructField("statusId",        IntegerType(), nullable=True),
])

# COMMAND ----------

# ── Read JSON ──────────────────────────────────────────────────────────────────
raw_path = f"/mnt/formula1dl/raw/{v_file_date}/results.json"

results_df = (
    spark.read
         .schema(results_schema)
         .json(raw_path)
)

print(f"[READ] results.json — {results_df.count()} rows")

# COMMAND ----------

# ── Rename to snake_case & add audit columns ───────────────────────────────────
results_renamed_df = (
    results_df
        .withColumnRenamed("resultId",        "result_id")
        .withColumnRenamed("raceId",          "race_id")
        .withColumnRenamed("driverId",        "driver_id")
        .withColumnRenamed("constructorId",   "constructor_id")
        .withColumnRenamed("positionText",    "position_text")
        .withColumnRenamed("positionOrder",   "position_order")
        .withColumnRenamed("fastestLap",      "fastest_lap")
        .withColumnRenamed("fastestLapTime",  "fastest_lap_time")
        .withColumnRenamed("fastestLapSpeed", "fastest_lap_speed")
        .withColumnRenamed("statusId",        "status_id")
        .withColumn("data_source",    lit(v_data_source))
        .withColumn("file_date",      lit(v_file_date))
        .withColumn("ingestion_date", current_timestamp())
)

# COMMAND ----------

# ── Deduplication guard — drop duplicate result_ids in source ─────────────────
results_deduped_df = results_renamed_df.dropDuplicates(["result_id"])

dupe_count = results_renamed_df.count() - results_deduped_df.count()
if dupe_count > 0:
    print(f"[WARN] Dropped {dupe_count} duplicate result_id(s)")

# COMMAND ----------

# ── Incremental write — overwrite only partitions in this batch ───────────────
# overwrite_partition is imported from common_functions via %run
overwrite_partition(results_deduped_df, "f1_bronze", "results", "race_id")

print(f"[WRITE] f1_bronze.results (incremental, partitioned by race_id)")

# COMMAND ----------

# ── Quick validation ───────────────────────────────────────────────────────────
display(spark.sql("""
    SELECT race_id, COUNT(*) AS result_count
    FROM f1_bronze.results
    WHERE file_date = '{v_file_date}'
    GROUP BY race_id
    ORDER BY race_id DESC
    LIMIT 10
""".replace("{v_file_date}", v_file_date)))

# COMMAND ----------

dbutils.notebook.exit("Success")
