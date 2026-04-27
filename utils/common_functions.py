# Databricks notebook source
# =============================================================================
# FORMULA 1 DATA PIPELINE — Common / Reusable Helper Functions
# =============================================================================
# Usage: at the top of any ingestion or transformation notebook, add:
#
#   %run ../utils/common_functions
#
# All functions below become available in that notebook's scope.
# =============================================================================

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp, lit, col
from delta.tables import DeltaTable

# COMMAND ----------

# ── 1. add_ingestion_date ──────────────────────────────────────────────────────
def add_ingestion_date(input_df: DataFrame) -> DataFrame:
    """
    Appends an `ingestion_date` column populated with the current UTC timestamp.

    Parameters
    ----------
    input_df : DataFrame
        Source DataFrame to enrich.

    Returns
    -------
    DataFrame
        Same schema plus `ingestion_date` (TimestampType).
    """
    return input_df.withColumn("ingestion_date", current_timestamp())

# COMMAND ----------

# ── 2. re_arrange_partition_column ────────────────────────────────────────────
def re_arrange_partition_column(input_df: DataFrame, partition_column: str) -> DataFrame:
    """
    Moves `partition_column` to the last position in the DataFrame schema.
    This is required when writing partitioned Delta tables so Spark does not
    complain about the partition column being in the middle of the schema.

    Parameters
    ----------
    input_df        : DataFrame
    partition_column: str — name of the column that will be used for partitioning

    Returns
    -------
    DataFrame with partition_column at the end.
    """
    column_list = [c for c in input_df.columns if c != partition_column]
    column_list.append(partition_column)
    return input_df.select(column_list)

# COMMAND ----------

# ── 3. overwrite_partition ────────────────────────────────────────────────────
def overwrite_partition(
    input_df        : DataFrame,
    db_name         : str,
    table_name      : str,
    partition_column: str,
) -> None:
    """
    Incrementally overwrites only the partitions present in `input_df`.

    Uses Delta Lake's `replaceWhere` option so only the affected partition
    values are replaced — leaving all other partitions untouched.

    Parameters
    ----------
    input_df         : DataFrame — new data to write
    db_name          : str       — target database (e.g. "f1_bronze")
    table_name       : str       — target table name
    partition_column : str       — column used for partitioning
    """
    output_df = re_arrange_partition_column(input_df, partition_column)

    # Collect distinct partition values present in this micro-batch
    partition_values = df_column_to_list(input_df, partition_column)

    if not partition_values:
        print(f"[WARN] overwrite_partition: no rows in input_df — skipping write to {db_name}.{table_name}")
        return

    replace_condition = f"{partition_column} IN ({', '.join(str(v) for v in partition_values)})"
    print(f"[INFO] overwrite_partition: replacing {db_name}.{table_name} where {replace_condition}")

    output_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option("replaceWhere", replace_condition) \
        .partitionBy(partition_column) \
        .saveAsTable(f"{db_name}.{table_name}")

# COMMAND ----------

# ── 4. df_column_to_list ──────────────────────────────────────────────────────
def df_column_to_list(input_df: DataFrame, column_name: str) -> list:
    """
    Extracts all distinct values of `column_name` as a plain Python list.

    Useful for building dynamic filter predicates (e.g. replaceWhere).

    Parameters
    ----------
    input_df    : DataFrame
    column_name : str

    Returns
    -------
    list of distinct values (type depends on column dtype).
    """
    return [row[column_name] for row in input_df.select(column_name).distinct().collect()]

# COMMAND ----------

# ── 5. merge_delta_data ───────────────────────────────────────────────────────
def merge_delta_data(
    input_df        : DataFrame,
    db_name         : str,
    table_name      : str,
    folder_path     : str,
    merge_condition : str,
    partition_column: str,
) -> None:
    """
    Upserts `input_df` into an existing Delta table using a MERGE statement.

    If the target table does not yet exist, it is created from `input_df`
    (initial load path).

    Parameters
    ----------
    input_df         : DataFrame — new/updated rows
    db_name          : str       — target database
    table_name       : str       — target table name
    folder_path      : str       — ADLS path where Delta files are stored
                                   e.g. "/mnt/formula1dl/presentation/driver_standings"
    merge_condition  : str       — SQL join condition, e.g.
                                   "tgt.result_id = src.result_id"
    partition_column : str       — partition column for the Delta table
    """
    spark.conf.set("spark.databricks.optimizer.dynamicPartitionPruning", "true")

    full_table_name = f"{db_name}.{table_name}"
    target_path     = f"{folder_path}/{table_name}"

    if spark.catalog.tableExists(full_table_name):
        delta_tbl = DeltaTable.forPath(spark, target_path)
        delta_tbl.alias("tgt") \
            .merge(input_df.alias("src"), merge_condition) \
            .whenMatchedUpdateAll() \
            .whenNotMatchedInsertAll() \
            .execute()
        print(f"[MERGE] Updated {full_table_name}")
    else:
        output_df = re_arrange_partition_column(input_df, partition_column)
        output_df.write \
            .format("delta") \
            .mode("overwrite") \
            .partitionBy(partition_column) \
            .saveAsTable(full_table_name)
        print(f"[CREATE] Created {full_table_name} (first load)")
