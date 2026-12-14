from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("source_catalog")
schema = spark.conf.get("source_schema")

# 1. Structural validation & parsing (drop rows with broken keys/LSN/op)
@dp.temporary_view(name="sessions_parsed_view")
@dp.expect_or_drop("valid_session_id", "session_id IS NOT NULL AND session_id != ''")
@dp.expect_or_drop("valid_lsn", "lsn IS NOT NULL")
@dp.expect_or_drop("valid_op", "op IN ('c', 'u', 'd')")
def sessions_parsed_view():
    return spark.readStream.table(f"{catalog}.{schema}.raw_sessions").select(
        F.lower(F.trim(F.col("op"))).alias("op"),
        F.expr("TRY_CAST(lsn AS BIGINT)").alias("lsn"),
        F.trim(F.col("session_id")).alias("session_id"),
        F.trim(F.col("learner_id")).alias("learner_id"),
        F.trim(F.col("tutor_id")).alias("tutor_id"),
        F.trim(F.col("programme")).alias("programme"),
        F.expr("TRY_CAST(scheduled_start AS TIMESTAMP)").alias("scheduled_start_utc"),
        F.lower(F.trim(F.col("status"))).alias("status"),
        F.expr("TRY_CAST(event_ts AS TIMESTAMP)").alias("event_ts"),
        F.col("_rescued_data"),
    )

# Business quality rules (evaluated on non-delete events)
BUSINESS_RULES = {
    "valid_schema_parse": "_rescued_data IS NULL",
    "valid_learner_id": "op = 'd' OR (learner_id IS NOT NULL AND learner_id != '')",
    "valid_status": "op = 'd' OR status IN ('booked', 'attended', 'no-show', 'cancelled')",
    "valid_scheduled_start": """
        op = 'd' OR (
            scheduled_start_utc IS NOT NULL
            AND scheduled_start_utc <= current_timestamp() + INTERVAL 1 YEAR
        )
    """,
}

ALL_BUSINESS_VALID = " AND ".join(f"({cond})" for cond in BUSINESS_RULES.values())

# 2. Quarantine rows failing business or parse checks
@dp.table(
    name="quarantine_sessions",
    comment="CDC session records failing business quality or schema parse checks",
)
def quarantine_sessions():
    return (
        spark.readStream.table("sessions_parsed_view")
        .filter(f"NOT ({ALL_BUSINESS_VALID})")
        .withColumn("_quarantined_at", F.current_timestamp())
    )

# 3. Clean stream feeding AUTO CDC
@dp.temporary_view(name="sessions_clean_view")
@dp.expect_all_or_drop(BUSINESS_RULES)
def sessions_clean_view():
    return spark.readStream.table("sessions_parsed_view")

# 4. Declare current-state Silver table
dp.create_streaming_table(
    name="stg_sessions",
    comment="Current-state tutoring sessions processed from MySQL CDC",
)

# 5. Apply CDC inserts, updates and deletes ordered by LSN
dp.create_auto_cdc_flow(
    target="stg_sessions",
    source="sessions_clean_view",
    keys=["session_id"],
    sequence_by=F.col("lsn"),
    apply_as_deletes=F.expr("op = 'd'"),
    except_column_list=["op", "_rescued_data"],
    stored_as_scd_type=1,
)
