from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("source_catalog")
schema = spark.conf.get("source_schema")

# Shared validation rules for both clean and quarantine streams
VALID_RULES = {
    "valid_contact_id": "contact_id IS NOT NULL AND contact_id != ''",
    "valid_interaction_id": "interaction_id IS NOT NULL AND interaction_id != ''",
    "valid_started_at": "started_at_utc IS NOT NULL",
    "valid_contact_type": "contact_type IN ('inbound', 'outbound')",
    "valid_schema_parse": "_rescued_data IS NULL",
    "non_negative_durations": """
        (wait_time_s IS NULL OR wait_time_s >= 0) AND
        (talk_time_s IS NULL OR talk_time_s >= 0) AND
        (hold_time_s IS NULL OR hold_time_s >= 0) AND
        (acw_time_s IS NULL OR acw_time_s >= 0)
    """,
}

ALL_VALID_EXPR = " AND ".join(f"({cond})" for cond in VALID_RULES.values())

# 1. Base transformation view (parses types & preserves new API page columns)
@dp.temporary_view(name="contacts_parsed_view")
def contacts_parsed_view():
    raw_df = spark.readStream.table(f"{catalog}.{schema}.raw_contacts")

    normalised_phone = F.regexp_replace(
        F.regexp_replace(F.trim(F.col("phone_number")), r"\s+", ""),
        r"^0",
        "+44",
    )

    known_cols = {
        "contact_id", "interaction_id", "contact_type", "queue",
        "phone_number", "started_at", "wait_time_s", "answered",
        "abandoned", "talk_time_s", "hold_time_s", "acw_time_s",
        "within_sl_threshold", "_rescued_data",
    }
    extra_api_cols = [
        F.col(c) for c in raw_df.columns
        if c not in known_cols and not c.startswith("_") and c not in {"page", "page_size"}
    ]

    return (
        raw_df.select(
            F.trim(F.col("contact_id")).alias("contact_id"),
            F.trim(F.col("interaction_id")).alias("interaction_id"),
            F.lower(F.trim(F.col("contact_type"))).alias("contact_type"),
            F.trim(F.col("queue")).alias("queue"),
            normalised_phone.alias("phone_number"),
            F.expr("TRY_CAST(started_at AS TIMESTAMP)").alias("started_at_utc"),
            F.expr("TRY_CAST(wait_time_s AS BIGINT)").alias("wait_time_s"),
            F.expr("TRY_CAST(answered AS BOOLEAN)").alias("answered"),
            F.expr("TRY_CAST(abandoned AS BOOLEAN)").alias("abandoned"),
            F.expr("TRY_CAST(talk_time_s AS BIGINT)").alias("talk_time_s"),
            F.expr("TRY_CAST(hold_time_s AS BIGINT)").alias("hold_time_s"),
            F.expr("TRY_CAST(acw_time_s AS BIGINT)").alias("acw_time_s"),
            F.expr("TRY_CAST(within_sl_threshold AS BOOLEAN)").alias("within_sl_threshold"),
            *extra_api_cols,
            F.col("_rescued_data"),
        )
        .withColumn(
            "handle_time_s",
            F.coalesce(F.col("talk_time_s"), F.lit(0))
            + F.coalesce(F.col("hold_time_s"), F.lit(0))
            + F.coalesce(F.col("acw_time_s"), F.lit(0)),
        )
    )

# 2. Quarantine table (captures failed rows instead of silently losing them)
@dp.table(
    name="quarantine_contacts",
    comment="Contact records failing data quality or schema parse checks",
)
def quarantine_contacts():
    return (
        spark.readStream.table("contacts_parsed_view")
        .filter(f"NOT ({ALL_VALID_EXPR})")
        .withColumn("_quarantined_at", F.current_timestamp())
    )

# 3. Clean stream feeding AUTO CDC (keeps _rescued_data so expect_all_or_drop can check it)
@dp.temporary_view(name="contacts_clean_view")
@dp.expect_all_or_drop(VALID_RULES)
def contacts_clean_view():
    return spark.readStream.table("contacts_parsed_view")

# 4. Declare deduplicated Silver contacts table
dp.create_streaming_table(
    name="stg_contacts",
    comment="Cleaned and deduplicated contact-centre interactions",
)

# 5. Deduplicate overlapping API pages (drops _rescued_data here)
dp.create_auto_cdc_flow(
    target="stg_contacts",
    source="contacts_clean_view",
    keys=["contact_id", "interaction_id"],
    sequence_by=F.col("started_at_utc"),
    except_column_list=["_rescued_data"],
    stored_as_scd_type=1,
)
