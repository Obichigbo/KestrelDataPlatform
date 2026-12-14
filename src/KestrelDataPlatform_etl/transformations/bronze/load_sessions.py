# Databricks notebook source

from pyspark.sql import functions as F
from KestrelDataPlatform.utils.schemas import sessions_cdc_raw_schema
from KestrelDataPlatform.utils.common import uc_object, audit_skipped_corrupt_files

# COMMAND ----------
# Configuration
dbutils.widgets.text("catalog", "kl_dev")
dbutils.widgets.text("schema", "bronze")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

source_path = f"/Volumes/{catalog}/bronze/raw_data/sessions/"
checkpoint_path = f"/Volumes/{catalog}/{schema}/checkpoints/sessions/"

# output
checkpoint_volume = uc_object(
    object_name="checkpoints",
    catalog=catalog,
    schema=schema,
    volume=True
)

audit_table = uc_object(
    object_name="quarantine_corrupt_files",
    catalog=catalog,
    schema=schema,
)

sessions_table = uc_object(
    object_name="raw_sessions",
    catalog=catalog,
    schema=schema,
)

# COMMAND ----------

# Incremental CDC ingestion
df_raw = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.includeExistingFiles", "true")
    .option("cloudFiles.allowOverwrites", "false")
    .option("multiLine", "false")
    .option("pathGlobFilter", "*.jsonl")
    .option("mode", "PERMISSIVE")
    .option("rescuedDataColumn", "_rescued_data")
    .option("ignoreCorruptFiles", "true")
    .schema(sessions_cdc_raw_schema)
    .load(source_path)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_load_timestamp", F.current_timestamp())
)

# COMMAND ----------

# Append CDC events to Bronze
query = (
    df_raw.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable(sessions_table)
)

# COMMAND ----------
query.awaitTermination()

# COMMAND ----------
# Audit recently modified files to log any skipped unreadable/corrupt files
skipped = audit_skipped_corrupt_files(
    spark=spark,
    dbutils=dbutils,
    source_path=source_path,
    bronze_table=sessions_table,
    audit_table=audit_table,
    source_dataset="sessions",
    lookback_days=2,
)

print(f"Audit complete: {skipped} corrupt/unreadable file(s) logged.")