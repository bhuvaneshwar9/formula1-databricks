# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Ingest constructors.json  (Bronze Layer)
# =============================================================================
# Source : /mnt/formula1dl/raw/constructors.json  (single-line JSON)
# Target : f1_bronze.constructors                 (Delta Lake)
# Load   : Full overwrite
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
from pyspark.sql.types     import StructType, StructField, IntegerType, StringType

# COMMAND ----------

# ── Schema ─────────────────────────────────────────────────────────────────────
constructors_schema = StructType([
    StructField("constructorId",  IntegerType(), nullable=False),
    StructField("constructorRef", StringType(),  nullable=True),
    StructField("name",           StringType(),  nullable=True),
    StructField("nationality",    StringType(),  nullable=True),
    StructField("url",            StringType(),  nullable=True),
])

# COMMAND ----------

# ── Read single-line JSON ──────────────────────────────────────────────────────
raw_path = f"/mnt/formula1dl/raw/{v_file_date}/constructors.json"

constructors_df = (
    spark.read
         .schema(constructors_schema)
         .json(raw_path)
)

print(f"[READ] constructors.json — {constructors_df.count()} rows")
constructors_df.printSchema()

# COMMAND ----------

# ── Drop url, rename ───────────────────────────────────────────────────────────
constructors_dropped_df = constructors_df.drop("url")

constructors_renamed_df = constructors_dropped_df.select(
    col("constructorId").alias("constructor_id"),
    col("constructorRef").alias("constructor_ref"),
    col("name"),
    col("nationality"),
)

# COMMAND ----------

# ── Audit columns ──────────────────────────────────────────────────────────────
constructors_final_df = (
    constructors_renamed_df
        .withColumn("data_source",    lit(v_data_source))
        .withColumn("file_date",      lit(v_file_date))
        .withColumn("ingestion_date", current_timestamp())
)

# COMMAND ----------

# ── Write Delta ────────────────────────────────────────────────────────────────
output_path = "/mnt/formula1dl/processed/constructors"

(
    constructors_final_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(output_path)
)

spark.sql("CREATE DATABASE IF NOT EXISTS f1_bronze")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS f1_bronze.constructors
    USING DELTA
    LOCATION '{output_path}'
""")

print(f"[WRITE] f1_bronze.constructors → {output_path}")

# COMMAND ----------

display(spark.read.format("delta").load(output_path))

# COMMAND ----------

dbutils.notebook.exit("Success")
