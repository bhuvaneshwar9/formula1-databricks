# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Ingest races.csv  (Bronze Layer)
# =============================================================================
# Source : /mnt/formula1dl/raw/races.csv
# Target : f1_bronze.races              (Delta Lake, partitioned by race_year)
# Load   : Full overwrite (re-partitioned by race_year for efficient queries)
# =============================================================================

# COMMAND ----------

dbutils.widgets.text("p_data_source", "")
dbutils.widgets.text("p_file_date",   "2021-03-21")

v_data_source = dbutils.widgets.get("p_data_source")
v_file_date   = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# %run ../utils/common_functions

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, lit, to_timestamp, concat
from pyspark.sql.types     import (
    StructType, StructField,
    IntegerType, StringType, DateType,
)

# COMMAND ----------

# ── Explicit schema (avoids inferSchema overhead on large files) ───────────────
races_schema = StructType([
    StructField("raceId",    IntegerType(), nullable=False),
    StructField("year",      IntegerType(), nullable=True),
    StructField("round",     IntegerType(), nullable=True),
    StructField("circuitId", IntegerType(), nullable=True),
    StructField("name",      StringType(),  nullable=True),
    StructField("date",      DateType(),    nullable=True),
    StructField("time",      StringType(),  nullable=True),   # kept as string for concat
    StructField("url",       StringType(),  nullable=True),
])

# COMMAND ----------

raw_path = f"/mnt/formula1dl/raw/{v_file_date}/races.csv"

races_df = (
    spark.read
         .option("header", "true")
         .schema(races_schema)
         .csv(raw_path)
)

print(f"[READ] races.csv — {races_df.count()} rows")

# COMMAND ----------

# ── Derive race_timestamp from date + time ─────────────────────────────────────
races_with_timestamp_df = races_df.withColumn(
    "race_timestamp",
    to_timestamp(concat(col("date").cast("string"), lit(" "), col("time")), "yyyy-MM-dd HH:mm:ss"),
)

# COMMAND ----------

# ── Select & rename ────────────────────────────────────────────────────────────
races_selected_df = races_with_timestamp_df.select(
    col("raceId").alias("race_id"),
    col("year").alias("race_year"),
    col("round"),
    col("circuitId").alias("circuit_id"),
    col("name").alias("race_name"),
    col("race_timestamp"),
)

# COMMAND ----------

# ── Audit columns ──────────────────────────────────────────────────────────────
races_final_df = (
    races_selected_df
        .withColumn("data_source",    lit(v_data_source))
        .withColumn("file_date",      lit(v_file_date))
        .withColumn("ingestion_date", current_timestamp())
)

# COMMAND ----------

# ── Write Delta partitioned by race_year ───────────────────────────────────────
output_path = "/mnt/formula1dl/processed/races"

(
    races_final_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("race_year")
        .save(output_path)
)

spark.sql("CREATE DATABASE IF NOT EXISTS f1_bronze")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS f1_bronze.races
    USING DELTA
    LOCATION '{output_path}'
""")

print(f"[WRITE] f1_bronze.races → {output_path} (partitioned by race_year)")

# COMMAND ----------

display(spark.sql("SELECT race_year, COUNT(*) AS race_count FROM f1_bronze.races GROUP BY race_year ORDER BY race_year DESC"))

# COMMAND ----------

dbutils.notebook.exit("Success")
