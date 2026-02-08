
from pyspark.sql.functions import *
from pyspark.sql.types import *



def clean_suppliers(df):

    valid_regions = ["NORTH", "SOUTH", "EAST", "WEST"]

    df_clean = (

        df

        # ------------------------------------------------
        # Supplier Name → Supplier_1, Supplier_2 ...
        # ------------------------------------------------
        .withColumn(
            "supplier_name",
            concat(lit("Supplier_"), monotonically_increasing_id() + 1)
        )


        # ------------------------------------------------
        # Email → Flag + Normalize
        # ------------------------------------------------
        .withColumn(
            "email_flag",
            when(col("contact_email").isNull() | (trim(col("contact_email")) == ""), 1)
            .otherwise(0)
        )

        .withColumn(
            "contact_email",
            when(col("email_flag") == 1, None)
            .otherwise(lower(col("contact_email")))
        )


        # ------------------------------------------------
        # Phone → Clean + Flag
        # ------------------------------------------------
        .withColumn(
            "phone_clean",
            regexp_replace(col("phone"), "[^0-9]", "")
        )

        .withColumn(
            "phone_flag",
            when(
                col("phone").isNull() |
                (length(col("phone_clean")) != 10) |
                (col("phone_clean") == "0000000000"),
                1
            ).otherwise(0)
        )

        .withColumn(
            "phone",
            when(col("phone_flag") == 1, None)
            .otherwise(col("phone_clean"))
        )

        .drop("phone_clean")


        # ------------------------------------------------
        # Rating Validation
        # ------------------------------------------------
        .withColumn("rating", col("rating").cast(DoubleType()))

        .withColumn(
            "rating",
            when(
                col("rating").isNull() |
                (col("rating") < 0) |
                (col("rating") > 5),
                3.0
            ).otherwise(col("rating"))
        )


        # ------------------------------------------------
        # Region → Validate + Flag
        # ------------------------------------------------
        .withColumn(
            "region_clean",
            upper(trim(col("region")))
        )

        .withColumn(
            "region_flag",
            when(
                col("region").isNull() |
                col("region_clean").isin("IN", "INDIA") |
                (~col("region_clean").isin(valid_regions)),
                1
            ).otherwise(0)
        )

        .withColumn(
            "region",
            when(col("region_flag") == 1, None)
            .otherwise(initcap(col("region_clean")))
        )

        .drop("region_clean")


        # ------------------------------------------------
        # Date → Validate + Flag
        # ------------------------------------------------
        .withColumn(
            "last_updated_clean",
            to_date(
                regexp_replace(col("last_updated"), "/", "-"),
                "yyyy-MM-dd"
            )
        )

        .withColumn(
            "date_flag",
            when(col("last_updated_clean").isNull(), 1)
            .otherwise(0)
        )

        .withColumn(
            "last_updated",
            when(col("date_flag") == 1, None)
            .otherwise(col("last_updated_clean"))
        )

        .drop("last_updated_clean")


        # ------------------------------------------------
        # Remove Duplicates
        # ------------------------------------------------
        .dropDuplicates(["supplier_id"])

    )

    return df_clean

