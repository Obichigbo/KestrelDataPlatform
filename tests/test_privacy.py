from databricks.sdk.runtime import spark
from pyspark.sql import functions as F
from KestrelDataPlatform.utils.privacy import create_pseudonymiser


def test_create_pseudonymiser_deterministic_and_null_safe():
    # 32-byte (64 hex characters) test key
    test_secret = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    pseudonymise = create_pseudonymiser(secret_key=test_secret, namespace="learner")

    df = spark.createDataFrame([("L001",), ("L001",), ("L002",), (None,)], ["learner_id"])
    rows = df.withColumn("pseudo_id", pseudonymise(F.col("learner_id"))).collect()

    assert rows[0]["pseudo_id"] == rows[1]["pseudo_id"]  # Deterministic
    assert rows[0]["pseudo_id"] != rows[2]["pseudo_id"]  # Distinct IDs differ
    assert rows[0]["pseudo_id"] != "L001"                # Raw ID is masked
    assert rows[3]["pseudo_id"] is None                  # Null-safe
