import hashlib
import hmac

from pyspark.sql import functions as F
from pyspark.sql.types import StringType


def create_pseudonymiser(
    secret_key: str,
    namespace: str = "learner",
):
    """
    Create a deterministic HMAC-SHA256 PySpark UDF.

    Parameters
    ----------
    secret_key : str
        Hexadecimal-encoded secret key of at least 32 bytes.
    namespace : str
        Domain separator for different pseudonymisation purposes.

    Returns
    -------
    UserDefinedFunction
        PySpark UDF returning a hexadecimal pseudonym.
    """
    key = bytes.fromhex(secret_key)

    if len(key) < 32:
        raise ValueError(
            "Secret key must contain at least 32 bytes."
        )

    @F.udf(returnType=StringType())
    def pseudonymise(value):
        if value is None:
            return None

        message = f"{namespace}:{value}".encode("utf-8")

        return hmac.new(
            key,
            message,
            hashlib.sha256,
        ).hexdigest()

    return pseudonymise

pii_columns = [
    "learner_email",
    "learner_phone",
    "phone_number",
    "guardian_phone",
    "postcode",
    "date_of_birth",
]