# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Race Results  (Silver Layer — INCREMENTAL)
# =============================================================================
# Source  : f1_bronze — circuits, races, drivers, constructors, results
# Target  : f1_silver.race_results  (Delta Lake, partitioned by race_id)
# Purpose : Denormalised race-result fact table joining all dimension tables
# Load    : Incremental — only race_ids present in this file_date batch
# =============================================================================

# COMMAND ----------

dbutils.widgets.text("p_file_date", "2021-03-21")
v_file_date = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# %run ../utils/common_functions

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, lit

# COMMAND ----------

# ── Read Bronze tables ─────────────────────────────────────────────────────────
circuits_df = spark.read.format("delta").load("/mnt/formula1dl/processed/circuits") \
    .select("circuit_id", col("location").alias("circuit_location"))

races_df = spark.read.format("delta").load("/mnt/formula1dl/processed/races") \
    .select(
        col("race_id"),
        col("race_year"),
        col("race_name"),
        col("race_timestamp").alias("race_date"),
        col("circuit_id"),
    )

drivers_df = spark.read.format("delta").load("/mnt/formula1dl/processed/drivers") \
    .select(
        col("driver_id"),
        col("driver_name"),
        col("nationality").alias("driver_nationality"),
    )

constructors_df = spark.read.format("delta").load("/mnt/formula1dl/processed/constructors") \
    .select(
        col("constructor_id"),
        col("name").alias("constructor_name"),
    )

# Only load results from this file_date batch (incremental filter)
results_df = spark.read.format("delta").load("/mnt/formula1dl/processed/results") \
    .filter(col("file_date") == v_file_date) \
    .select(
        col("result_id"),
        col("race_id"),
        col("driver_id"),
        col("constructor_id"),
        col("grid"),
        col("fastest_lap"),
        col("time").alias("race_time"),
        col("points"),
        col("position"),
        col("file_date"),
    )

print(f"[READ] Results for file_date={v_file_date}: {results_df.count()} rows")

# COMMAND ----------

# ── Join all tables ────────────────────────────────────────────────────────────
race_results_df = (
    results_df
        .join(races_df,        "race_id",        "inner")
        .join(circuits_df,     "circuit_id",     "inner")
        .join(drivers_df,      "driver_id",      "inner")
        .join(constructors_df, "constructor_id", "inner")
)

# COMMAND ----------

# ── Select final columns in presentation order ─────────────────────────────────
race_results_final_df = (
    race_results_df
        .select(
            col("race_id"),
            col("race_year"),
            col("race_name"),
            col("race_date"),
            col("circuit_location"),
            col("driver_name"),
            col("driver_nationality"),
            col("constructor_name"),
            col("grid"),
            col("fastest_lap"),
            col("race_time"),
            col("points"),
            col("position"),
            col("file_date"),
        )
        .withColumn("created_date", current_timestamp())
)

print(f"[TRANSFORM] Race results joined — {race_results_final_df.count()} rows")

# COMMAND ----------

# ── Write Silver — incremental partition overwrite ─────────────────────────────
spark.sql("CREATE DATABASE IF NOT EXISTS f1_silver")

overwrite_partition(race_results_final_df, "f1_silver", "race_results", "race_id")

print(f"[WRITE] f1_silver.race_results (partitioned by race_id)")

# COMMAND ----------

# ── Spot-check ─────────────────────────────────────────────────────────────────
display(spark.sql("""
    SELECT race_year,
           race_name,
           driver_name,
           constructor_name,
           position,
           points
    FROM f1_silver.race_results
    ORDER BY race_year DESC, race_id, position
    LIMIT 20
"""))

# COMMAND ----------

dbutils.notebook.exit("Success")
