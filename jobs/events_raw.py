
from pyspark.sql.functions import *
from pyspark.sql.types import *


def clean_events_with_flags(df):

    # Keep only valid event_id rows
    df = df.filter(col("event_id").isNotNull())

    # =====================================================
    # TEXT COLUMNS CLEANING + FLAGS
    # =====================================================

    text_columns = [
        "event_type",
        "event_city",
        "event_state",
        "delay_reason",
        "reported_by"
    ]

    for c in text_columns:
        df = df.withColumn(
            f"{c}_flag",
            when(col(c).isNull() | (trim(col(c)) == ""), lit(1)).otherwise(lit(0))
        )

        df = df.withColumn(
            c,
            when(col(c).isNull() | (trim(col(c)) == ""), lit("UNKNOWN"))
            .otherwise(upper(trim(col(c))))
        )

    # =====================================================
    # TIMESTAMP CLEANING + FLAG
    # =====================================================

    df = df.withColumn(
        "event_timestamp_clean",
        to_timestamp(
            when(
                col("event_timestamp").isNull() |
                col("event_timestamp").like("INVALID%"),
                lit("1900-01-01 00:00:00")
            ).otherwise(col("event_timestamp")),
            "yyyy/MM/dd HH:mm:ss"
        )
    )

    df = df.withColumn(
        "event_timestamp_flag",
        when(col("event_timestamp_clean").isNull(), lit(1))
        .otherwise(lit(0))
    )

    df = df.withColumn("event_timestamp", col("event_timestamp_clean"))

    # =====================================================
    # CLEANUP
    # =====================================================

    df = df.drop("event_timestamp_clean")

    return df
