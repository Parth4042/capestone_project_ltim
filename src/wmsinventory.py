from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType
from pyspark.sql.functions import col


# ---------------- SCHEMA ----------------
def inventorySchema():
    return StructType([
        StructField("warehouse_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("available_qty", IntegerType(), True),
        StructField("last_updated", DateType(), True)
    ])


# ---------------- CORE CLEAN INVENTORY LOGIC ----------------
def cleanseInventory(df):
    """
    Pure inventory snapshot cleansing logic.
    """

    # 1. Deduplicate snapshot records
    df = df.dropDuplicates(
        ["warehouse_id", "product_id", "last_updated"]
    )

    # 2. Data quality flags
    df = df.withColumn(
        "is_negative_inventory",
        col("available_qty") < 0
    ).withColumn(
        "is_zero_inventory",
        col("available_qty") == 0
    ).withColumn(
        "is_timestamp_missing",
        col("last_updated").isNull()
    )

    return df


# ---------------- PUBLIC ENTRY POINT (USED BY main.py) ----------------
def readAndCleanInventory(spark, path):
    """
    Entry point for main.py.
    Reads inventory CSV and returns cleaned inventory DataFrame.
    """

    raw_df = spark.read.csv(
        path,
        schema=inventorySchema(),
        header=True
    )

    clean_df = cleanseInventory(raw_df)
    return clean_df


# ---------------- DRIVER (LOCAL TESTING ONLY) ----------------
if __name__ == "__main__":

    spark = SparkSession.builder \
        .appName("clean_wms_inventory") \
        .master("local[*]") \
        .getOrCreate()

    df = readAndCleanInventory(
        spark,
        "../data/wms_inventory.csv"
    )

    
