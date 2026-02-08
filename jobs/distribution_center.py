from pyspark.sql.functions import *
from pyspark.sql.types import *

def clean_distribution_centers(dcs):

    df = dcs.filter(col("dc_id").isNotNull())


    df = df.withColumn( 
    "capacity_raw",
    regexp_replace(col("capacity"), "[^0-9-]", "")
)

    df = df.withColumn( 
    "capacity_int",
    col("capacity_raw").cast(IntegerType())
)

    # Flag: Null OR Negative OR Large
    df = df.withColumn(
        "capacity_flag",
        when(
            col("capacity_int").isNull() |
            (col("capacity_int") < 0) |
            (col("capacity_int") > 50000),
            lit(1)
        ).otherwise(lit(0))
    )

    # Replace: Null → 0, Large → 9999, Keep Negative
    df = df.withColumn(
        "capacity",
        when(col("capacity_int").isNull(), lit(0))        # Null → 0
    .when(col("capacity_int") == "LARGE", lit(9999))                # Large → 9999
    .otherwise(col("capacity_int"))                  # Keep negative + valid
    )



    # ----------------------------
    # Manager Cleaning
    # ----------------------------

    df = df.withColumn(
        "manager_clean",
        when(
            col("manager").isNull() |
            (trim(col("manager")) == "") |
            (lower(col("manager")) == "unknown"),
            lit("Unknown")
        ).otherwise(initcap(trim(col("manager"))))
    )

    df = df.withColumn(
        "manager_flag",
        when(
            col("manager").isNull() |
            (trim(col("manager")) == "") |
            (lower(col("manager")) == "unknown"),
            lit(1)
        ).otherwise(lit(0))
    )

    df = df.withColumn("manager", col("manager_clean"))


    # ----------------------------
    # Date Cleaning
    # ----------------------------

    df = df.withColumn(
        "last_updated_date",
        to_date(
            regexp_replace(col("last_updated"), "/", "-"),
            "yyyy-MM-dd"
        )
    )

    df = df.withColumn(
        "last_updated_flag",
        when(col("last_updated_date").isNull(), lit(1))
        .otherwise(lit(0))
    )

    df = df.withColumn("last_updated", col("last_updated_date"))


    # ----------------------------
    # Text Standardization
    # ----------------------------

    df = df.withColumn("dc_name", initcap(trim(col("dc_name")))) \
           .withColumn("city", initcap(trim(col("city")))) \
           .withColumn("state", upper(trim(col("state"))))

    df = df.withColumn(
        "state",
        when(col("state") == "MH", lit("Maharashtra"))
        .otherwise(initcap(col("state")))
    )


    # ----------------------------
    # Cleanup
    # ----------------------------

    df = df.drop(
        "capacity_raw",
        "capacity_int",
        "manager_clean",
        "last_updated_date"
    )

    df = df.dropDuplicates(["dc_id"])

    return df


# ----------------------------------------
# Example Run
# ----------------------------------------



