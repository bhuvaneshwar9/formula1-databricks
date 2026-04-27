# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Ingest qualifying  (Bronze Layer — INCREMENTAL)
# =============================================================================
# Source : /mnt/formula1dl/raw/{file_date}/qualifying/  (folder of multi-line JSONs)
# Target : f1_bronze.qualifying  (Delta Lake, partitioned by race_id)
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
qualifying_schema = StructType([
    StructField("qualifyId",     IntegerType(), nullable=False),
    StructField("raceId",        IntegerType(), nullable=True),
    StructField("driverId",      IntegerType(), nullable=True),
    StructField("constructorId", IntegerType(), nullable=True),
    StructField("number",        IntegerType(), nullable=True),
    StructField("position",      IntegerType(), nullable=True),
    StructField("q1",            StringType(),  nullable=True),   # "1:18.273"
    StructField("q2",            StringType(),  nullable=True),
    StructField("q3",            StringType(),  nullable=True),
])

# COMMAND ----------

# ── Read folder of multi-line JSONs ───────────────────────────────────────────
raw_folder = f"/mnt/formula1dl/raw/{v_file_date}/qualifying"

qualifying_df = (
    spark.read
         .schema(qualifying_schema)
         .option("multiLine", True)
         .json(raw_folder)
)

print(f"[READ] qualifying folder '{raw_folder}' — {qualifying_df.count()} rows")
qualifying_df.printSchema()

# COMMAND ----------

# ── Rename & audit ─────────────────────────────────────────────────────────────
qualifying_final_df = (
    qualifying_df
        .withColumnRenamed("qualifyId",     "qualify_id")
        .withColumnRenamed("raceId",        "race_id")
        .withColumnRenamed("driverId",      "driver_id")
        .withColumnRenamed("constructorId", "constructor_id")
        .withColumn("data_source",    lit(v_data_source))
        .withColumn("file_date",      lit(v_file_date))
        .withColumn("ingestion_date", current_timestamp())
)

# COMMAND ----------

# ── Incremental write ──────────────────────────────────────────────────────────
overwrite_partition(qualifying_final_df, "f1_bronze", "qualifying", "race_id")

print(f"[WRITE] f1_bronze.qualifying (incremental, partitioned by race_id)")

# COMMAND ----------

# ── Validation ─────────────────────────────────────────────────────────────────
display(spark.sql("""
    SELECT race_id,
           COUNT(*)  AS qualifiers,
           SUM(CASE WHEN q3 IS NOT NULL THEN 1 ELSE 0 END) AS q3_participants
    FROM f1_bronze.qualifying
    GROUP BY race_id
    ORDER BY race_id DESC
    LIMIT 10
"""))

# COMMAND ----------

dbutils.notebook.exit("Success")
