from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DateType
from pyspark.sql.functions import col, trim, upper, when, lead, lit
from pyspark.sql.window import Window


# ---------------- SCHEMA ----------------
def supplierSchema():
    return StructType([
        StructField("supplier_id", StringType(), True),
        StructField("supplier_name", StringType(), True),
        StructField("city", StringType(), True),
        StructField("contract_start_date", DateType(), True),
        StructField("contract_end_date", DateType(), True)
    ])


# ---------------- CITY STANDARDIZATION ----------------
def standardizeCity(col_name):
    return when(upper(trim(col(col_name))) == "BOMBAY", "Mumbai") \
        .otherwise(trim(col(col_name)))


# ---------------- CORE CLEAN + SCD LOGIC ----------------
def cleanseSuppliers(df):
    """
    Pure SCD Type-2 transformation logic.
    Takes raw supplier DataFrame and returns SCD2-compliant DataFrame.
    """

    # 1. Standardize text
    df = df.withColumn("supplier_name", trim(col("supplier_name"))) \
           .withColumn("city", standardizeCity("city"))

    # 2. Remove exact duplicates
    df = df.dropDuplicates([
        "supplier_id",
        "supplier_name",
        "city",
        "contract_start_date",
        "contract_end_date"
    ])

    # 3. Flag invalid date ranges
    df = df.withColumn(
        "is_invalid_record",
        col("contract_end_date") < col("contract_start_date")
    )

    # 4. SCD window
    w = Window.partitionBy("supplier_id") \
              .orderBy(col("contract_start_date"))

    # 5. Calculate next start date
    df = df.withColumn(
        "next_start_date",
        lead("contract_start_date").over(w)
    )

    # 6. Fix end dates
    df = df.withColumn(
        "effective_end_date",
        when(
            col("next_start_date").isNotNull(),
            col("next_start_date") - lit(1)
        ).otherwise(col("contract_end_date"))
    )

    # 7. Current record flag
    df = df.withColumn(
        "is_current",
        col("effective_end_date") == lit("9999-12-31")
    )

    # 8. Rename start date
    df = df.withColumnRenamed(
        "contract_start_date",
        "effective_start_date"
    )

    return df.drop("next_start_date")


# ---------------- PUBLIC ENTRY POINT (USED BY main.py) ----------------
def readAndCleanSuppliers(spark, path):
    """
    Entry point for main.py.
    Reads supplier CSV and returns SCD-2 cleaned supplier DataFrame.
    """
    raw_df = spark.read.csv(
        path,
        schema=supplierSchema(),
        header=True
    )

    clean_df = cleanseSuppliers(raw_df)
    return clean_df


# ---------------- DRIVER (LOCAL TESTING ONLY) ----------------
if __name__ == "__main__":

    spark = SparkSession.builder \
        .appName("clean_supplier_scd2") \
        .master("local[*]") \
        .getOrCreate()

    df = readAndCleanSuppliers(
        spark,
        "../data/erp_suppliers.csv"
    )

    df.show(truncate=False)
