from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from pyspark.sql.functions import col


# ---------------- SCHEMA ----------------
def dispatchSchema():
    return StructType([
        StructField("shipment_id", StringType(), True),
        StructField("warehouse_id", StringType(), True),
        StructField("dispatch_time", TimestampType(), True)
    ])


# ---------------- CORE CLEAN DISPATCH LOGIC ----------------
def cleanseDispatch(dispatch_df, shipment_df):
    """
    Pure dispatch cleansing logic.
    Validates dispatch against shipment data.
    """

    # Join with shipments to validate shipment & supplier
    df = dispatch_df.join(
        shipment_df.select("shipment_id", "shipment_date", "supplier_id"),
        on="shipment_id",
        how="left"
    )

    # Flags
    df = df.withColumn(
        "is_orphan_dispatch",
        col("shipment_date").isNull()
    ).withColumn(
        "is_dispatch_time_missing",
        col("dispatch_time").isNull()
    ).withColumn(
        "is_dispatch_before_shipment",
        col("dispatch_time") < col("shipment_date")
    ).withColumn(
        "is_supplier_missing",
        col("supplier_id").isNull()
    )

    return df


# ---------------- PUBLIC ENTRY POINT (USED BY main.py) ----------------
def readAndCleanDispatch(spark, path, shipment_df):
    """
    Entry point for main.py.
    Reads dispatch CSV and returns cleaned dispatch DataFrame.
    """

    dispatch_df = spark.read.csv(
        path,
        schema=dispatchSchema(),
        header=True
    )

    clean_df = cleanseDispatch(dispatch_df, shipment_df)
    return clean_df


# ---------------- DRIVER (LOCAL TESTING ONLY) ----------------
if __name__ == "__main__":

    spark = SparkSession.builder \
        .appName("clean_wms_dispatch") \
        .master("local[*]") \
        .getOrCreate()

    # Local test data
    shipments_df = spark.read.csv(
        "../data/tms_shipments.csv",
        header=True
    )

    df = readAndCleanDispatch(
        spark,
        "../data/wms_dispatch.csv",
        shipments_df
    )
    
