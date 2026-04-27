# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Ingest drivers.json  (Bronze Layer)
# =============================================================================
# Source : /mnt/formula1dl/raw/drivers.json  (nested JSON — name struct)
# Target : f1_bronze.drivers                 (Delta Lake)
# Load   : Full overwrite
#
# Notable: drivers.json contains a nested `name` object with
#          { forename, surname } — we flatten and concatenate these.
# =============================================================================

# COMMAND ----------

dbutils.widgets.text("p_data_source", "")
dbutils.widgets.text("p_file_date",   "2021-03-21")

v_data_source = dbutils.widgets.get("p_data_source")
v_file_date   = dbutils.widgets.get("p_file_date")

# COMMAND ----------

# %run ../utils/common_functions

# COMMAND ----------

from pyspark.sql.functions import col, concat, lit, current_timestamp
from pyspark.sql.types     import (
    StructType, StructField,
    IntegerType, StringType, DateType,
)

# COMMAND ----------

# ── Schema (with nested name struct) ──────────────────────────────────────────
name_schema = StructType([
    StructField("forename", StringType(), nullable=True),
    StructField("surname",  StringType(), nullable=True),
])

drivers_schema = StructType([
    StructField("driverId",    IntegerType(), nullable=False),
    StructField("driverRef",   StringType(),  nullable=True),
    StructField("number",      IntegerType(), nullable=True),
    StructField("code",        StringType(),  nullable=True),
    StructField("name",        name_schema,   nullable=True),   # nested struct
    StructField("dob",         DateType(),    nullable=True),
    StructField("nationality", StringType(),  nullable=True),
    StructField("url",         StringType(),  nullable=True),
])

# COMMAND ----------

# ── Read JSON ──────────────────────────────────────────────────────────────────
raw_path = f"/mnt/formula1dl/raw/{v_file_date}/drivers.json"

drivers_df = (
    spark.read
         .schema(drivers_schema)
         .json(raw_path)
)

print(f"[READ] drivers.json — {drivers_df.count()} rows")
drivers_df.printSchema()

# COMMAND ----------

# ── Flatten & rename ───────────────────────────────────────────────────────────
# Concatenate forename + surname into a single driver_name column
drivers_final_df = (
    drivers_df
        .withColumn("driver_name",    concat(col("name.forename"), lit(" "), col("name.surname")))
        .withColumn("data_source",    lit(v_data_source))
        .withColumn("file_date",      lit(v_file_date))
        .withColumn("ingestion_date", current_timestamp())
        .select(
            col("driverId").alias("driver_id"),
            col("driverRef").alias("driver_ref"),
            col("number"),
            col("code"),
            col("driver_name"),
            col("dob").alias("date_of_birth"),
            col("nationality"),
            col("data_source"),
            col("file_date"),
            col("ingestion_date"),
        )
)

# COMMAND ----------

# ── Write Delta ────────────────────────────────────────────────────────────────
output_path = "/mnt/formula1dl/processed/drivers"

(
    drivers_final_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(output_path)
)

spark.sql("CREATE DATABASE IF NOT EXISTS f1_bronze")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS f1_bronze.drivers
    USING DELTA
    LOCATION '{output_path}'
""")

print(f"[WRITE] f1_bronze.drivers → {output_path}")

# COMMAND ----------

display(drivers_final_df.select("driver_id", "driver_name", "date_of_birth", "nationality").limit(10))

# COMMAND ----------

dbutils.notebook.exit("Success")
