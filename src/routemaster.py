from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import col, when, trim, upper


# ---------------- SCHEMA ----------------
def routeSchema():
    return StructType([
        StructField("origin_city", StringType(), True),
        StructField("destination_city", StringType(), True),
        StructField("standard_distance_km", IntegerType(), True)
    ])


# ---------------- CITY STANDARDIZATION ----------------
def standardizeCity(col_name):
    return when(upper(trim(col(col_name))) == "BOMBAY", "Mumbai") \
        .when(upper(trim(col(col_name))) == "MYSURU", "Mysore") \
        .otherwise(trim(col(col_name)))


# ---------------- CORE CLEAN ROUTES LOGIC ----------------
def cleanseRoutes(df):
    """
    Pure route master cleansing logic.
    """

    # 1. Standardize cities
    df = df.withColumn("origin_city_std", standardizeCity("origin_city")) \
           .withColumn("destination_city_std", standardizeCity("destination_city"))

    # 2. Deduplicate routes
    df = df.dropDuplicates(["origin_city_std", "destination_city_std"])

    # 3. Flags
    df = df.withColumn(
        "is_distance_missing",
        col("standard_distance_km").isNull()
    ).withColumn(
        "is_same_city_route",
        col("origin_city_std") == col("destination_city_std")
    )

    return df


# ---------------- PUBLIC ENTRY POINT (USED BY main.py) ----------------
def readAndCleanRoutes(spark, path):
    """
    Entry point for main.py.
    Reads route master CSV and returns cleaned route DataFrame.
    """

    raw_df = spark.read.csv(
        path,
        schema=routeSchema(),
        header=True
    )

    clean_df = cleanseRoutes(raw_df)
    return clean_df


# ---------------- DRIVER (LOCAL TESTING ONLY) ----------------
if __name__ == "__main__":

    spark = SparkSession.builder \
        .appName("clean_route_master") \
        .master("local[*]") \
        .getOrCreate()

    df = readAndCleanRoutes(
        spark,
        "../data/route_master.csv"
    )

    
