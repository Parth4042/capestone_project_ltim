
from pyspark.sql.functions import *

def clean_shipments(df):

    # -------------------------------
    # Standardize Order ID → ORD00XXX
    # -------------------------------
    df = df.withColumn(
    "order_id",
    concat(
        lit("ORD"),
        lpad(
            regexp_extract(col("order_id"), r"(\d+)", 1),
            3,
            "0"
        )
     )
    )


    # -------------------------------
    # Clean Shipment Status
    # -------------------------------
    df = df.withColumn(
        "shipment_status",
        initcap(trim(col("shipment_status")))
    )

    # -------------------------------
    # Standardize Date Columns
    # -------------------------------
    df = df.withColumn(
        "ship_date",
        to_date(regexp_replace(col("ship_date"), "/", "-"), "yyyy-MM-dd")
    ).withColumn(
        "expected_delivery_date",
        to_date(regexp_replace(col("expected_delivery_date"), "/", "-"), "yyyy-MM-dd")
    ).withColumn(
        "actual_delivery_date",
        to_date(regexp_replace(col("actual_delivery_date"), "/", "-"), "yyyy-MM-dd")
    ).withColumn(
        "created_at",
        to_date(regexp_replace(col("created_at"), "/", "-"), "yyyy-MM-dd")
    )

    # -------------------------------
    # Create NULL Flag Columns
    # -------------------------------
    df = df.withColumn(
        "ship_date_is_null_flag",
        when(col("ship_date").isNull(), 1).otherwise(0)
    ).withColumn(
        "expected_delivery_date_is_null_flag",
        when(col("expected_delivery_date").isNull(), 1).otherwise(0)
    ).withColumn(
        "actual_delivery_date_is_null_flag",
        when(col("actual_delivery_date").isNull(), 1).otherwise(0)
    ).withColumn(
        "created_at_is_null_flag",
        when(col("created_at").isNull(), 1).otherwise(0)
    )

    # -------------------------------
    # Handle Missing Actual Delivery
    # -------------------------------
    df = df.withColumn(
        "actual_delivery_date",
        when(
            col("actual_delivery_date").isNull(),
            col("expected_delivery_date")
        ).otherwise(col("actual_delivery_date"))
    )

    # -------------------------------
    # Remove Duplicate Shipments
    # -------------------------------
    df = df.dropDuplicates(["shipment_id"])

    return df


