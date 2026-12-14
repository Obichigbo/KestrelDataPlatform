import time
from pyspark.sql import SparkSession, functions as F


def uc_object(
    object_name: str,
    catalog: str,
    schema: str,
    volume: bool = False,
) -> str:
    """
    Validate catalog existence and create schema if necessary.

    If volume=True, create a managed volume if it does not exist.
    Otherwise, check table existence.

    Return the fully qualified object name.
    """
    spark = SparkSession.getActiveSession()

    if spark is None:
        raise RuntimeError("No active Spark session found.")

    # Check catalog existence
    catalogs = [c.name for c in spark.catalog.listCatalogs()]

    if catalog not in catalogs:
        raise ValueError(
            f"Catalog {catalog} does not exist or is not accessible."
        )

    # Create schema if not exists
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`"
    )

    # Construct fully qualified object name
    full_object_name = f"{catalog}.{schema}.{object_name}"

    if volume:
        spark.sql(
            f"CREATE VOLUME IF NOT EXISTS "
            f"`{catalog}`.`{schema}`.`{object_name}`"
        )
        print(f"Volume {full_object_name} is available.")
    elif spark.catalog.tableExists(full_object_name):
        print(f"Table {full_object_name} exists.")
    else:
        print(f"Table {full_object_name} does not exist.")

    return full_object_name



def audit_skipped_corrupt_files(
    spark: SparkSession,
    dbutils,
    source_path: str,
    bronze_table: str,
    audit_table: str,
    source_dataset: str,
    lookback_days: int = 2,
) -> int:
    """
    Compares recently modified non-empty files in a source Volume directory
    against recent _source_file entries in Bronze, logging skipped/corrupt files.
    """
    cutoff_ms = int((time.time() - (lookback_days * 86400)) * 1000)

    # 1. Only inspect non-empty files modified within the lookback window
    recent_files = [
        (f.path, f.size)
        for f in dbutils.fs.ls(source_path)
        if not f.isDir() and f.size > 0 and f.modificationTime >= cutoff_ms
    ]

    if not recent_files:
        return 0

    volume_files_df = (
        spark.createDataFrame(recent_files, schema=["raw_path", "file_size_bytes"])
        .withColumn("file_path", F.regexp_replace(F.col("raw_path"), r"^dbfs:", ""))
        .drop("raw_path")
    )

    # 2. Only scan Bronze partitions/files loaded within the lookback window (+1 day buffer)
    ingested_files_df = (
        spark.table(bronze_table)
        .filter(F.col("_load_timestamp") >= F.current_timestamp() - F.expr(f"INTERVAL {lookback_days + 1} DAYS"))
        .select(F.regexp_replace(F.col("_source_file"), r"^dbfs:", "").alias("file_path"))
        .distinct()
    )

    corrupt_files_df = (
        volume_files_df.join(ingested_files_df, on="file_path", how="left_anti")
        .withColumn("source_dataset", F.lit(source_dataset))
        .withColumn("detected_at", F.current_timestamp())
    )

    # 3. Avoid duplicate alerts if the same corrupt file was already logged within the window
    if spark.catalog.tableExists(audit_table):
        already_logged_df = (
            spark.table(audit_table)
            .filter(
                (F.col("source_dataset") == source_dataset)
                & (F.col("detected_at") >= F.current_timestamp() - F.expr(f"INTERVAL {lookback_days + 1} DAYS"))
            )
            .select("file_path")
            .distinct()
        )
        corrupt_files_df = corrupt_files_df.join(already_logged_df, on="file_path", how="left_anti")

    skipped_count = corrupt_files_df.count()
    if skipped_count > 0:
        corrupt_files_df.write.mode("append").saveAsTable(audit_table)

    return skipped_count
