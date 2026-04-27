# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Driver Standings  (Gold Layer)
# =============================================================================
# Source  : f1_silver.race_results
# Target  : f1_gold.driver_standings  (Delta Lake, partitioned by race_year)
# Purpose : Cumulative championship standings per driver per season
#           with rank() window function for championship position
# Load    : Incremental via merge_delta_data (upsert by race_year + driver_name)
# =============================================================================

# COMMAND ----------

dbutils.widgets.text("p_file_date", "2021-03-21")
v_file_date = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# %run ../utils/common_functions

# COMMAND ----------

from pyspark.sql.functions import (
    col, sum as _sum, count, when, current_timestamp, lit,
)
from pyspark.sql.window import Window
from pyspark.sql.functions import rank

# COMMAND ----------

# ── Read Silver — only race_years touched by this file_date ───────────────────
# First find which race_years are in this batch
race_results_df = spark.read.table("f1_silver.race_results") \
    .filter(col("file_date") == v_file_date)

# Get the race_years present in this batch
race_year_list = df_column_to_list(race_results_df, "race_year")

if not race_year_list:
    print(f"[WARN] No data found for file_date={v_file_date} — exiting")
    dbutils.notebook.exit("No data")

print(f"[INFO] Processing race years: {race_year_list}")

# Reload full silver data for those years to get correct cumulative totals
race_results_full_df = spark.read.table("f1_silver.race_results") \
    .filter(col("race_year").isin(race_year_list))

# COMMAND ----------

# ── Aggregate: points & wins per driver per season ────────────────────────────
driver_standings_df = (
    race_results_full_df
        .groupBy("race_year", "driver_name", "driver_nationality", "constructor_name")
        .agg(
            _sum("points").alias("total_points"),
            count(when(col("position") == 1, True)).alias("wins"),
            count("race_id").alias("total_races"),
        )
)

# COMMAND ----------

# ── Championship rank per season ───────────────────────────────────────────────
# Drivers ranked highest-points first; ties broken by wins
season_window = Window \
    .partitionBy("race_year") \
    .orderBy(col("total_points").desc(), col("wins").desc())

driver_standings_final_df = (
    driver_standings_df
        .withColumn("driver_standing", rank().over(season_window))
        .withColumn("file_date",       lit(v_file_date))
        .withColumn("created_date",    current_timestamp())
)

display(driver_standings_final_df.filter(col("race_year") == max(race_year_list))
        .orderBy("driver_standing").limit(20))

# COMMAND ----------

# ── Write Gold — merge/upsert ──────────────────────────────────────────────────
spark.sql("CREATE DATABASE IF NOT EXISTS f1_gold")

merge_condition = """
    tgt.driver_name = src.driver_name
    AND tgt.race_year  = src.race_year
"""

merge_delta_data(
    input_df         = driver_standings_final_df,
    db_name          = "f1_gold",
    table_name       = "driver_standings",
    folder_path      = "/mnt/formula1dl/presentation",
    merge_condition  = merge_condition,
    partition_column = "race_year",
)

print(f"[WRITE] f1_gold.driver_standings (upserted, partitioned by race_year)")

# COMMAND ----------

# ── Champion per season ────────────────────────────────────────────────────────
display(spark.sql("""
    SELECT race_year,
           driver_name,
           driver_nationality,
           constructor_name,
           total_points,
           wins
    FROM f1_gold.driver_standings
    WHERE driver_standing = 1
    ORDER BY race_year DESC
"""))

# COMMAND ----------

dbutils.notebook.exit("Success")
