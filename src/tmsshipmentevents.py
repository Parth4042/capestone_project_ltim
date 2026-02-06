from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from pyspark.sql.functions import col, when, upper, row_number, min, max
from pyspark.sql.window import Window


# ---------------- SCHEMA ----------------
def tmsEventSchema():
    return StructType([
        StructField("shipment_id", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("event_status", StringType(), True),
        StructField("location", StringType(), True)
    ])


# ---------------- CORE CLEANSING LOGIC ----------------
def cleanseShipmentEvents(df):
    """
    Pure transformation logic.
    Takes raw events DataFrame and returns cleaned events DataFrame.
    """

    # Flag missing event_time
    df = df.withColumn(
        "is_event_time_missing",
        col("event_time").isNull()
    )

    # Window for sequencing events
    seq_window = Window.partitionBy("shipment_id") \
                       .orderBy(col("event_time").asc_nulls_last())

    df = df.withColumn(
        "event_sequence",
        row_number().over(seq_window)
    )

    # Identify FIRST Picked time
    picked_window = Window.partitionBy("shipment_id")

    df = df.withColumn(
        "picked_time",
        min(
            when(upper(col("event_status")) == "PICKED", col("event_time"))
        ).over(picked_window)
    )

    # Identify FINAL Delivered time
    df = df.withColumn(
        "delivered_time",
        max(
            when(upper(col("event_status")) == "DELIVERED", col("event_time"))
        ).over(picked_window)
    )

    # Flag late-arriving events
    df = df.withColumn(
        "is_late_event",
        (col("event_time") > col("delivered_time")) &
        col("delivered_time").isNotNull()
    )

    return df


# ---------------- SHIPMENT LEVEL SUMMARY ----------------
def buildEventSummary(clean_events_df):
    """
    Aggregates event-level data to shipment-level timeline.
    """

    return clean_events_df.groupBy("shipment_id").agg(
        min("picked_time").alias("pickup_time"),
        max("delivered_time").alias("delivery_time"),
        max(
            when(col("delivered_time").isNotNull(), 1).otherwise(0)
        ).alias("has_delivery_event"),
        max(
            when(col("is_event_time_missing") | col("is_late_event"), 1).otherwise(0)
        ).alias("event_data_quality_issue")
    )


# ---------------- PUBLIC ENTRY POINT (USED BY main.py) ----------------
def readAndCleanEvents(spark, path):
    """
    Entry point for main.py
    """
    raw_df = spark.read.csv(
        path,
        schema=tmsEventSchema(),
        header=True
    )

    clean_df = cleanseShipmentEvents(raw_df)
    return clean_df


# ---------------- DRIVER (LOCAL TESTING ONLY) ----------------
if __name__ == "__main__":

    spark = SparkSession.builder \
        .appName("clean_shipment_events") \
        .master("local[*]") \
        .getOrCreate()

    df = readAndCleanEvents(
        spark,
        "../data/tms_shipment_events.csv"
    )
    
    summary_df = buildEventSummary(df)
   
