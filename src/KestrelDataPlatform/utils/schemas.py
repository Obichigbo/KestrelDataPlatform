from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

contact_raw_schema = StructType([
    StructField("page", IntegerType(), True),
    StructField("page_size", IntegerType(), True),
    StructField(
        "data",
        ArrayType(
            StructType([
                StructField("contact_id", StringType(), True),
                StructField("interaction_id", StringType(), True),
                StructField("contact_type", StringType(), True),
                StructField("queue", StringType(), True),
                StructField("phone_number", StringType(), True),
                StructField("started_at", StringType(), True),
                StructField("wait_time_s", LongType(), True),
                StructField("answered", BooleanType(), True),
                StructField("abandoned", BooleanType(), True),
                StructField("talk_time_s", LongType(), True),
                StructField("hold_time_s", LongType(), True),
                StructField("acw_time_s", LongType(), True),
                StructField("within_sl_threshold", BooleanType(), True),
            ])
        ),
        True,
    ),
])

learners_raw_schema = StructType([
    StructField("learner_id", StringType(), True),
    StructField("learner_ref", StringType(), True),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("date_of_birth", StringType(), True),
    StructField("postcode", StringType(), True),
    StructField("school_code", StringType(), True),
    StructField("guardian_phone", StringType(), True),
    StructField("updated_at", StringType(), True),
])

sessions_cdc_raw_schema = StructType([
    StructField("op", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("learner_id", StringType(), True),
    StructField("tutor_id", StringType(), True),
    StructField("programme", StringType(), True),
    StructField("scheduled_start", StringType(), True),
    StructField("status", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("lsn", LongType(), True),
])
