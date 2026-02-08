from pyspark.sql.functions import *
from pyspark.sql.types import *

def cleanRoute(df):
    return (
        df
        .withColumn("origin_city", initcap(col("origin_city")))
        .withColumn("destination_city", initcap(col("destination_city")))
        .withColumn("route_type", initcap(col("route_type")))
        .withColumn(
            "is_active",
            when(col("is_active").isin("Y", "Yes"), lit("Y")).otherwise(lit("N"))
        )
        .withColumn(
            "last_updated",
            to_date(regexp_replace(col("last_updated"), "/", "-"), "yyyy-MM-dd")
        )
        .dropDuplicates(["route_id"])
    )

def markFlase(df):
    return (
        df
        .withColumn("distance_km_int", col("distance_km").cast(IntegerType()))
        .withColumn("expected_transit_days_int", col("expected_transit_days").cast(IntegerType()))

        .withColumn("route_id_is_null_invalid",
                    when(col("route_id").isNull() | (trim(col("route_id")) == ""), 1).otherwise(0))

        .withColumn("origin_city_is_null_invalid",
                    when(col("origin_city").isNull() | (trim(col("origin_city")) == ""), 1).otherwise(0))

        .withColumn("origin_state_is_null_invalid",
                    when(col("origin_state").isNull() | (trim(col("origin_state")) == ""), 1).otherwise(0))

        .withColumn("destination_city_is_null_invalid",
                    when(col("destination_city").isNull() | (trim(col("destination_city")) == ""), 1).otherwise(0))

        .withColumn("destination_state_is_null_invalid",
                    when(col("destination_state").isNull() | (trim(col("destination_state")) == ""), 1).otherwise(0))

        .withColumn("distance_km_is_null_invalid",
                    when(col("distance_km_int").isNull() | (col("distance_km_int") <= 0), 1).otherwise(0))

        .withColumn("expected_transit_days_is_null_invalid",
                    when(col("expected_transit_days_int").isNull() | (col("expected_transit_days_int") < 0), 1).otherwise(0))

        .withColumn("route_type_is_null_invalid",
                    when(col("route_type").isNull() | (trim(col("route_type")) == ""), 1).otherwise(0))

        .withColumn("is_active_is_null_invalid",
                    when(col("is_active").isNull(), 1).otherwise(0))

        .withColumn("last_updated_is_null_invalid",
                    when(col("last_updated").isNull(), 1).otherwise(0))

        .drop("distance_km_int", "expected_transit_days_int")
    )

def clean_dcs(dcs):
    return markFlase(cleanRoute(dcs))
