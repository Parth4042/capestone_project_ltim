from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType
from pyspark.sql.functions import col, when, upper, trim, row_number
from pyspark.sql.window import Window


# ---------------- SPARK SESSION ----------------
def createSpark():
    return SparkSession.builder \
        .appName('clean_data') \
        .master('local[*]') \
        .getOrCreate()


# ---------------- SCHEMA ----------------
def tmsShipmentSch():
    return StructType([
        StructField("shipment_id", StringType(), True),
        StructField("order_id", StringType(), True),
        StructField("supplier_id", StringType(), True),
        StructField("origin_city", StringType(), True),
        StructField("destination_city", StringType(), True),
        StructField("shipment_date", DateType(), True),
        StructField("expected_delivery_date", DateType(), True),
        StructField("actual_delivery_date", DateType(), True),
        StructField("shipment_status", StringType(), True),
        StructField("distance_km", IntegerType(), True)
    ])


# ---------------- READ DATA ----------------
def createDataframe(spark, path, schema):
    return spark.read.csv(path, schema=schema, header=True)


# ---------------- CITY STANDARDIZATION ----------------
from pyspark.sql.functions import col, when, upper, trim

def standardizeCity(col_name):

    city = upper(trim(col(col_name)))

    return (
        when(city.isin("MUMBAI", "BOMBAY" , "mumbai"), "Mumbai")
        .when(city.isin("PUNE", "POONA" , "pune" ), "Pune")
        .when(city.isin("NAGPUR"), "Nagpur")
        .when(city.isin("NASHIK", "NASIK"), "Nashik")
        .when(city.isin("THANE"), "Thane")
        .when(city.isin("NAVI MUMBAI"), "Navi Mumbai")
        .when(city.isin("KALYAN"), "Kalyan")
        .when(city.isin("DOMBIVLI"), "Dombivli")
        .when(city.isin("SOLAPUR"), "Solapur")
        .when(city.isin("KOLHAPUR"), "Kolhapur")
        .when(city.isin("SANGLI"), "Sangli")
        .when(city.isin("SATARA"), "Satara")
        .when(city.isin("AMRAVATI"), "Amravati")
        .when(city.isin("AKOLA"), "Akola")
        .when(city.isin("JALGAON"), "JALGAON")
        .when(city.isin("CHANDRAPUR"), "Chandrapur")
        .when(city.isin("LATUR"), "Latur")
        .when(city.isin("NANDED"), "Nanded")
        .otherwise(trim(col(col_name)))   
    )



# ---------------- CORE CLEANSING LOGIC ----------------
def cleanseShipments(df):
    """
    Pure transformation logic.
    Takes a DataFrame and returns a cleaned DataFrame.
    """

    # 1. Remove records with blank shipment_id
    df = df.filter(col("shipment_id").isNotNull())

    # 2. Standardize cities
    df = df.withColumn("origin_city_std", standardizeCity("origin_city")) \
           .withColumn("destination_city_std", standardizeCity("destination_city"))

    # 3. DATA QUALITY FLAGS
    df = df.withColumn(
        "is_supplier_missing",
        col("supplier_id").isNull()
    ).withColumn(
        "is_destination_missing",
        col("destination_city").isNull()
    ).withColumn(
        "is_delivery_pending",
        col("actual_delivery_date").isNull()
    )

    # 4. BUSINESS LOGIC FLAGS
    df = df.withColumn(
        "is_negative_distance",
        col("distance_km") < 0
    ).withColumn(
        "is_zero_distance_intercity",
        (col("distance_km") == 0) &
        (col("origin_city_std") != col("destination_city_std"))
    ).withColumn(
        "is_same_city",
        col("origin_city_std") == col("destination_city_std")
    ).withColumn(
        "is_status_date_mismatch",
        (upper(col("shipment_status")) == "DELIVERED") &
        col("actual_delivery_date").isNull()
    )

    # 5. DEDUPLICATION (GRAIN ENFORCEMENT)
    window_spec = Window.partitionBy("shipment_id").orderBy(
        col("actual_delivery_date").desc_nulls_last(),
        col("shipment_date").desc_nulls_last()
    )

    df = df.withColumn("row_num", row_number().over(window_spec)) \
           .filter(col("row_num") == 1) \
           .drop("row_num")

    return df


# ---------------- PUBLIC ENTRY POINT (USED BY main.py) ----------------
def readAndCleanShipments(spark, path):
   
    raw_df = createDataframe(
        spark,
        path,
        tmsShipmentSch()
    )

    clean_df = cleanseShipments(raw_df)
    return clean_df


# ---------------- DRIVER CODE (LOCAL TESTING ONLY) ----------------
if __name__ == "__main__":

    spark = createSpark()

    df = readAndCleanShipments(
        spark,
        "../data/tms_shipments.csv"
    )