from pyspark import pipelines as dp
from pyspark.sql import functions as F
from KestrelDataPlatform.utils.privacy import create_pseudonymiser

# Pipeline configuration
catalog = spark.conf.get("source_catalog")
schema = spark.conf.get("source_schema")
source_table = f"{catalog}.{schema}.raw_learners"

# Pseudonymisation configuration
secret_key = dbutils.secrets.get(
    scope="kestrel-secrets",
    key="learner-hmac-key",
)

pseudonymise = create_pseudonymiser(
    secret_key=secret_key,
    namespace="learner-ref",
)

# Generate the weighted sum using positional weights from 10 to 1.
MOD11_WEIGHTED_SUM = " + ".join(
    f"TRY_CAST(SUBSTR(learner_ref, {position}, 1) AS INT) * {weight}"
    for position, weight in enumerate(range(10, 0, -1), start=1)
)

# Validate the reference format and Modulus 11 checksum.
MOD11_VALID_EXPR = f"""
    COALESCE(
        learner_ref RLIKE '^[0-9]{{10}}$'
        AND ({MOD11_WEIGHTED_SUM}) % 11 = 0,
        FALSE
    )
"""

# 1. Structural validation & Modulus 11 check on raw learner_ref
structural_rules = {
    "valid_learner_id": "learner_id IS NOT NULL AND TRIM(learner_id) != ''",
}

@dp.temporary_view(name="learners_validated")
@dp.expect_all(structural_rules) # should be expect_all_or_fail in prod, but i used warn just to allow end to-end-demo
@dp.expect_or_drop("valid_schema_parse", "_rescued_data IS NULL")
@dp.expect_or_drop("valid_mod11_check_digit", f"learner_ref IS NOT NULL AND ({MOD11_VALID_EXPR})")
def learners_source():
    return spark.readStream.table(source_table).withColumn(
        "learner_ref", F.upper(F.trim(F.col("learner_ref")))
    )

# 2. Quarantine rows with invalid Modulus 11 check digits or corrupt parse
@dp.table(
    name="quarantine_learners",
    comment="Learner records failing Modulus 11 check digit validation or schema parsing",
)
def quarantine_learners():
    return (
        spark.readStream.table(source_table)
        .withColumn("learner_ref", F.upper(F.trim(F.col("learner_ref"))))
        .filter(f"_rescued_data IS NOT NULL OR learner_ref IS NULL OR NOT ({MOD11_VALID_EXPR})")
        .withColumn("_quarantined_at", F.current_timestamp())
    )

# 3. Clean and pseudonymise valid records
@dp.temporary_view(name="learners_cleaned")
@dp.expect(
    "valid_pseudonym",
    "pseudo_learner_ref IS NOT NULL AND pseudo_learner_ref RLIKE '^[a-f0-9]{64}$'",
) # should be expect_or_fail in prod, but i used warn just to allow end to-end-demo
def learners_cleaned():
    return spark.readStream.table("learners_validated").select(
        F.trim(F.col("learner_id")).alias("learner_id"),
        pseudonymise(F.col("learner_ref")).alias("pseudo_learner_ref"),
        F.trim(F.col("first_name")).alias("first_name"),
        F.trim(F.col("last_name")).alias("last_name"),
        F.expr("TRY_CAST(date_of_birth AS DATE)").alias("date_of_birth"),
        F.upper(F.trim(F.col("postcode"))).alias("postcode"),
        F.trim(F.col("school_code")).alias("school_code"),
        F.regexp_replace(
            F.regexp_replace(F.trim(F.col("guardian_phone")), r"\s+", ""),
            r"^0", "+44",
        ).alias("guardian_phone"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"),
    )

# 4. Declare the internal SCD Type 2 streaming table
dp.create_streaming_table(
    name="learners_scd2",
    comment="Internal learner SCD Type 2 history",
    private=True,
)

# 5. Apply SCD Type 2 changes
dp.create_auto_cdc_flow(
    target="learners_scd2",
    source="learners_cleaned",
    keys=["learner_id"],
    sequence_by=F.col("updated_at"),
    except_column_list=["updated_at"],
    stored_as_scd_type=2,
)

# 6. Publish the Silver learner history
@dp.materialized_view(
    name="stg_learners",
    comment="Cleaned learner attributes with SCD Type 2 history",
)
def stg_learners():
    return spark.read.table("learners_scd2").select(
        "learner_id",
        "pseudo_learner_ref",
        "first_name",
        "last_name",
        "date_of_birth",
        "postcode",
        "school_code",
        "guardian_phone",
        F.col("__START_AT").alias("valid_from"),
        F.col("__END_AT").alias("valid_to"),
        F.col("__END_AT").isNull().alias("is_current"),
    )
