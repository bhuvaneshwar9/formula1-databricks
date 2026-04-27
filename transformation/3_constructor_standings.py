# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Constructor Standings  (Gold Layer)
# =============================================================================
# Source  : f1_silver.race_results
# Target  : f1_gold.constructor_standings  (Delta, partitioned by race_year)
# Purpose : Cumulative Constructors' Championship standings per season
# Load    : Incremental via merge_delta_data (upsert by race_year + constructor)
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
from pyspark.sql.window   import Window
from pyspark.sql.functions import rank

# COMMAND ----------

# ── Identify race_years in this batch ─────────────────────────────────────────
race_results_batch_df = spark.read.table("f1_silver.race_results") \
    .filter(col("file_date") == v_file_date)

race_year_list = df_column_to_list(race_results_batch_df, "race_year")

if not race_year_list:
    print(f"[WARN] No data found for file_date={v_file_date} — exiting")
    dbutils.notebook.exit("No data")

print(f"[INFO] Processing race years: {race_year_list}")

# Full data for those years (cumulative totals per season)
race_results_full_df = spark.read.table("f1_silver.race_results") \
    .filter(col("race_year").isin(race_year_list))

# COMMAND ----------

# ── Aggregate: points & wins per constructor per season ───────────────────────
constructor_standings_df = (
    race_results_full_df
        .groupBy("race_year", "constructor_name")
        .agg(
            _sum("points").alias("total_points"),
            count(when(col("position") == 1, True)).alias("wins"),
            count("race_id").alias("total_races"),
        )
)

# COMMAND ----------

# ── Championship rank per season ───────────────────────────────────────────────
season_window = Window \
    .partitionBy("race_year") \
    .orderBy(col("total_points").desc(), col("wins").desc())

constructor_standings_final_df = (
    constructor_standings_df
        .withColumn("constructor_standing", rank().over(season_window))
        .withColumn("file_date",            lit(v_file_date))
        .withColumn("created_date",         current_timestamp())
)

display(constructor_standings_final_df
        .filter(col("race_year") == max(race_year_list))
        .orderBy("constructor_standing").limit(15))

# COMMAND ----------

# ── Write Gold — merge/upsert ──────────────────────────────────────────────────
spark.sql("CREATE DATABASE IF NOT EXISTS f1_gold")

merge_condition = """
    tgt.constructor_name = src.constructor_name
    AND tgt.race_year      = src.race_year
"""

merge_delta_data(
    input_df         = constructor_standings_final_df,
    db_name          = "f1_gold",
    table_name       = "constructor_standings",
    folder_path      = "/mnt/formula1dl/presentation",
    merge_condition  = merge_condition,
    partition_column = "race_year",
)

print(f"[WRITE] f1_gold.constructor_standings (upserted, partitioned by race_year)")

# COMMAND ----------

# ── Champions per season ───────────────────────────────────────────────────────
display(spark.sql("""
    SELECT race_year,
           constructor_name,
           total_points,
           wins,
           total_races
    FROM f1_gold.constructor_standings
    WHERE constructor_standing = 1
    ORDER BY race_year DESC
"""))

# COMMAND ----------

dbutils.notebook.exit("Success")
