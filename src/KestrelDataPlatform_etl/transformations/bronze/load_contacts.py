# Databricks notebook source
from pyspark.sql import functions as F
from KestrelDataPlatform.utils.common import uc_object, audit_skipped_corrupt_files

# COMMAND ----------
# Configuration
dbutils.widgets.text("catalog", "kl_dev")
dbutils.widgets.text("schema", "bronze")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

source_path = f"/Volumes/{catalog}/bronze/raw_data/contacts/"
checkpoint_path = f"/Volumes/{catalog}/{schema}/checkpoints/contacts/"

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
    schema=schema
)

contacts_table = uc_object(
    object_name="raw_contacts",
    catalog=catalog,
    schema=schema
)
# COMMAND ----------
# Read JSON files incrementally
df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("ignoreCorruptFiles", "true")
    .option("rescuedDataColumn", "_rescued_data")
    .option("cloudFiles.schemaLocation", f"{checkpoint_path}schema")
    .option("multiLine", "true")
    .load(source_path)
)

# Flatten JSON and add ingestion metadata
bronze_df = (
    df.withColumn("record", F.explode("data"))
    .select("record.*", "*")
    .drop("data", "record")
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_load_timestamp", F.current_timestamp())
)

# COMMAND ----------
# Write incrementally to Bronze Delta table
query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{checkpoint_path}offsets")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(contacts_table)
)

# COMMAND ----------
query.awaitTermination()

# COMMAND ----------
# Audit recently modified files to log any skipped unreadable/corrupt files
skipped = audit_skipped_corrupt_files(
    spark=spark,
    dbutils=dbutils,
    source_path=source_path,
    bronze_table=contacts_table,
    audit_table=audit_table,
    source_dataset="contacts",
    lookback_days=2,
)

print(f"Audit complete: {skipped} corrupt/unreadable file(s) logged.")
