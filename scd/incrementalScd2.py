from pyspark.sql.functions import *
from pyspark.sql.types import *

def incremental_scd2(df, spark, target_path):
    """
    Implements Incremental + SCD Type 2
    Business key  : route_id
    Change column : last_updated
    """

    # First run (no target exists)
    try:
        targetDF = spark.read.parquet(target_path) # here we have data of tommorow
    except:
        return (
            df                                                  # df from routes_raw.py
            .withColumn("effective_from", current_date())
            .withColumn("effective_to", lit(None).cast(DateType()))
            .withColumn("is_current", lit("Y"))
        )
    
    # Only current records from target
    currentDF = targetDF.filter(col("is_current") == "Y")

    # Join incoming all data with current target available with us in parquet
    joinedDF = (
        df.alias("src")
        .join(
            currentDF.alias("tgt"),
            on="route_id",
            how="left"
        )
    )

    # ---------------- NEW RECORDS ----------------
    newRecords = (
        joinedDF
        .filter(col("tgt.route_id").isNull())
        .select("src.*")
        .withColumn("effective_from", current_date())
        .withColumn("effective_to", lit(None).cast(DateType()))
        .withColumn("is_current", lit("Y"))
    )

    # ---------------- UPDATED RECORDS ----------------
    updated = joinedDF.filter(
        col("tgt.route_id").isNotNull() &
        col("src.last_updated").isNotNull() &
        col("tgt.last_updated").isNotNull() &
        (col("src.last_updated") > col("tgt.last_updated"))
    )

    # Expire old version
    expired = (
        updated
        .select("tgt.*")
        .withColumn("effective_to", current_date())
        .withColumn("is_current", lit("N"))
    )

    # Insert new version
    newVersion = (
        updated
        .select("src.*")
        .withColumn("effective_from", current_date())
        .withColumn("effective_to", lit(None).cast(DateType()))
        .withColumn("is_current", lit("Y"))
    )

    # Final table
    finalDF = (
        targetDF
        .unionByName(expired)
        .unionByName(newVersion)
        .unionByName(newRecords)
    )

    return finalDF
