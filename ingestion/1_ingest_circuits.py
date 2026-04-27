# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Ingest circuits.csv  (Bronze Layer)
# =============================================================================
# Source : /mnt/formula1dl/raw/circuits.csv   (Ergast Developer API)
# Target : f1_bronze.circuits                 (Delta Lake)
# Load   : Full overwrite (circuits data is static / rarely changes)
# =============================================================================

# COMMAND ----------

# Widget for file date (used to track which raw file was processed)
dbutils.widgets.text("p_data_source", "")
dbutils.widgets.text("p_file_date",   "2021-03-21")

v_data_source = dbutils.widgets.get("p_data_source")
v_file_date   = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# Load shared utility functions
# %run ../utils/common_functions

# COMMAND ----------

# ── Imports ────────────────────────────────────────────────────────────────────
from pyspark.sql.functions import col, current_timestamp, lit
from pyspark.sql.types     import (
    StructType, StructField,
    IntegerType, StringType, DoubleType,
)

# COMMAND ----------

# ── Schema definition ──────────────────────────────────────────────────────────
circuits_schema = StructType([
    StructField("circuitId",  IntegerType(), nullable=False),
    StructField("circuitRef", StringType(),  nullable=True),
    StructField("name",       StringType(),  nullable=True),
    StructField("location",   StringType(),  nullable=True),
    StructField("country",    StringType(),  nullable=True),
    StructField("lat",        DoubleType(),  nullable=True),
    StructField("lng",        DoubleType(),  nullable=True),
    StructField("alt",        IntegerType(), nullable=True),
    StructField("url",        StringType(),  nullable=True),
])

# COMMAND ----------

# ── Read raw CSV ───────────────────────────────────────────────────────────────
raw_path = f"/mnt/formula1dl/raw/{v_file_date}/circuits.csv"

circuits_df = (
    spark.read
         .option("header", "true")
         .schema(circuits_schema)
         .csv(raw_path)
)

print(f"[READ] circuits.csv — {circuits_df.count()} rows")
circuits_df.printSchema()

# COMMAND ----------

# ── Select & rename columns ────────────────────────────────────────────────────
# Drop: url (no analytical value)
circuits_selected_df = circuits_df.select(
    col("circuitId").alias("circuit_id"),
    col("circuitRef").alias("circuit_ref"),
    col("name"),
    col("location"),
    col("country"),
    col("lat").alias("latitude"),
    col("lng").alias("longitude"),
    col("alt").alias("altitude"),
)

# COMMAND ----------

# ── Add audit columns ──────────────────────────────────────────────────────────
circuits_final_df = (
    circuits_selected_df
        .withColumn("data_source",    lit(v_data_source))
        .withColumn("file_date",      lit(v_file_date))
        .withColumn("ingestion_date", current_timestamp())
)

# COMMAND ----------

# ── Write Delta — full overwrite ───────────────────────────────────────────────
output_path = "/mnt/formula1dl/processed/circuits"

(
    circuits_final_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(output_path)
)

# Register (or refresh) the table in the metastore
spark.sql("CREATE DATABASE IF NOT EXISTS f1_bronze")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS f1_bronze.circuits
    USING DELTA
    LOCATION '{output_path}'
""")

print(f"[WRITE] f1_bronze.circuits → {output_path}")

# COMMAND ----------

# ── Verification ───────────────────────────────────────────────────────────────
display(spark.read.format("delta").load(output_path))

# COMMAND ----------

# Exit with success value for use in pipeline jobs
dbutils.notebook.exit("Success")
