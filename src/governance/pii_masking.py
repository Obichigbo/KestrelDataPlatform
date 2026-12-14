# Databricks notebook source

from KestrelDataPlatform.utils.privacy import pii_columns

# COMMAND ----------

# Discover Unity Catalog catalogs

catalogs = [
    row.table_catalog
    for row in spark.sql(
        """
        SELECT DISTINCT table_catalog
        FROM system.information_schema.tables
        WHERE table_catalog NOT IN (
            'delta_share',
            'governance',
            'kobai_genie_spaces_accelerator_kit',
            'samples',
            'system'
        )
        AND table_catalog NOT LIKE '__databricks_internal%'
        """
    ).collect()
]

print(f"\nDiscovered catalogs: {catalogs}")

# COMMAND ----------

# Create governance catalog and security schema

spark.sql(
    """
    CREATE CATALOG IF NOT EXISTS governance
    """
)

spark.sql(
    """
    CREATE SCHEMA IF NOT EXISTS governance.security
    """
)

# COMMAND ----------


def create_classification_tag():
    """Create the governed PII classification tag if it does not exist."""

    tags = spark.sql("SHOW GOVERNED TAGS").collect()
    existing = {row[0] for row in tags}

    if "classification" in existing:
        print("Governed tag already exists")
        return

    spark.sql(
        """
        CREATE GOVERNED TAG classification
        DESCRIPTION 'PII classification used by Unity Catalog masking policies'
        VALUES ('pii_str', 'pii_int')
        """
    )

    print("Governed tag 'classification' created.")


# COMMAND ----------


def create_mask_functions():
    """Create masking functions for string and integer PII columns."""

    # String masking function
    spark.sql(
        """
        CREATE OR REPLACE FUNCTION governance.security.mask_string(value STRING)
        RETURNS STRING
        RETURN CASE
            WHEN is_member('admins') THEN value
            ELSE 'REDACTED'
        END
        """
    )

    # Integer masking function
    spark.sql(
        """
        CREATE OR REPLACE FUNCTION governance.security.mask_int(value INT)
        RETURNS INT
        RETURN CASE
            WHEN is_member('admins') THEN value
            ELSE -1
        END
        """
    )

    print("Created masking functions in governance catalog")


# COMMAND ----------


def create_mask_policies():
    """Create catalog-level ABAC policies for classified PII columns."""

    for catalog in catalogs:
        # print(f"Granting ALL PRIVILEGES permission to admin ON {catalog}")

        # spark.sql(
        #     f"""
        #     GRANT ALL PRIVILEGES
        #     ON CATALOG {catalog}
        #     TO `admin`
        #     """
        # )

        print(f"Creating policies in {catalog}")

        # String masking policy
        spark.sql(
            f"""
            CREATE OR REPLACE POLICY pii_string_mask
            ON CATALOG {catalog}
            COLUMN MASK governance.security.mask_string
            TO `account users`
            FOR TABLES
            MATCH COLUMNS
                has_tag_value('classification', 'pii_str') AS masked_col
            ON COLUMN masked_col
            """
        )

        # Integer masking policy
        spark.sql(
            f"""
            CREATE OR REPLACE POLICY pii_int_mask
            ON CATALOG {catalog}
            COLUMN MASK governance.security.mask_int
            TO `account users`
            FOR TABLES
            MATCH COLUMNS
                has_tag_value('classification', 'pii_int') AS masked_col
            ON COLUMN masked_col
            """
        )

        print(f"Created masking policies in {catalog}")


# COMMAND ----------


def apply_pii_tags_to_catalog():
    """Discover and classify PII columns across Unity Catalog tables."""

    pii_columns_lower = {column.lower() for column in pii_columns}

    for catalog in catalogs:
        tables = spark.sql(
            f"""
            SELECT table_schema, table_name
            FROM {catalog}.information_schema.tables
            WHERE table_type IN ('MANAGED', 'EXTERNAL', 'STREAMING_TABLE', 'MATERIALIZED_VIEW')
                AND table_schema NOT IN ('information_schema', 'system')
                AND table_name NOT LIKE 'event_log_%'
            """
        ).collect()

        print(f"Found {len(tables)} tables in {catalog}")

        tagged_columns = []

        for table in tables:
            table_name = (
                f"{catalog}."
                f"{table['table_schema']}."
                f"{table['table_name']}"
            )

            schema = spark.table(table_name).schema

            for field in schema:
                if field.name.lower() not in pii_columns_lower:
                    continue

                data_type = field.dataType.simpleString().lower()

                if data_type == "string":
                    classification = "pii_str"

                elif data_type in ("int", "bigint", "long"):
                    classification = "pii_int"

                else:
                    print(
                        f"Skipping {table_name}.{field.name} "
                        f"({data_type})"
                    )
                    continue

                spark.sql(
                    f"""
                    ALTER TABLE {table_name}
                    ALTER COLUMN `{field.name}`
                    SET TAGS ('classification' = '{classification}')
                    """
                )

                tagged_columns.append(f"{table_name}.{field.name}")

                print(
                    f"Tagged {table_name}.{field.name} "
                    f"as {classification}"
                )

        print("\nTagged Columns")
        print("==============")

        for column in tagged_columns:
            print(column)

        print(f"\nTotal tagged columns: {len(tagged_columns)}")


# COMMAND ----------

# Run governance configuration
create_classification_tag()
create_mask_functions()
create_mask_policies()
apply_pii_tags_to_catalog()