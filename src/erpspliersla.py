from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import col, when, lit


# ---------------- SCHEMA ----------------
def supplierSlaSchema():
    return StructType([
        StructField("supplier_id", StringType(), True),
        StructField("sla_hours", IntegerType(), True)
    ])


# ---------------- CORE CLEAN SLA LOGIC ----------------
def cleanseSupplierSla(sla_df, supplier_df):

    DEFAULT_SLA = 72

    # 1. Filter ONLY current suppliers (SCD-2 rule)
    current_suppliers_df = supplier_df.filter(col("is_current") == True) \
                                       .select("supplier_id")

    # 2. Flag missing SLA
    sla_df = sla_df.withColumn(
        "is_sla_missing",
        col("sla_hours").isNull()
    )

    # 3. Apply default SLA
    sla_df = sla_df.withColumn(
        "sla_hours_final",
        when(col("sla_hours").isNull(), lit(DEFAULT_SLA))
        .otherwise(col("sla_hours"))
    )

    # 4. Flag defaulted SLA
    sla_df = sla_df.withColumn(
        "is_sla_defaulted",
        col("sla_hours").isNull()
    )

    # 5. Join ONLY current suppliers (prevents duplicates)
    sla_df = sla_df.join(
        current_suppliers_df,
        on="supplier_id",
        how="left"
    )

    # 6. Orphan SLA detection
    sla_df = sla_df.withColumn(
        "is_orphan_sla",
        col("supplier_id").isNull()
    )

    return sla_df



# ---------------- PUBLIC ENTRY POINT ----------------
def readAndCleanSupplierSla(spark, sla_path, supplier_df):
    """
    Entry point for main.py.
    Reads supplier SLA CSV and returns cleaned SLA DataFrame.
    """

    sla_df = spark.read.csv(
        sla_path,
        schema=supplierSlaSchema(),
        header=True
    )

    clean_df = cleanseSupplierSla(sla_df, supplier_df)
    return clean_df


# ---------------- DRIVER (LOCAL TESTING ONLY) ----------------
if __name__ == "__main__":

    spark = SparkSession.builder \
        .appName("clean_supplier_sla") \
        .master("local[*]") \
        .getOrCreate()

    supplier_df = spark.read.csv(
        "../data/erp_suppliers.csv",
        header=True
    )

    df = readAndCleanSupplierSla(
        spark,
        "../data/erp_supplier_sla.csv",
        supplier_df
    )

    df.show(truncate=False)
