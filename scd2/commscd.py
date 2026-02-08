from pyspark.sql.functions import *
from pyspark.sql.types import *

BUSINESS_COLS = [
    "origin_city",
    "origin_state",
    "destination_city",
    "destination_state",
    "distance_km",
    "expected_transit_days",
    "route_type",
    "is_active"
]

def apply_scd2(incoming_df, existing_df):

    today = current_date()

    # ===============================
    # FIRST LOAD (NO EXISTING DATA)
    # ===============================
    if existing_df is None:
        return (
            incoming_df
            .withColumn("start_date", today)
            .withColumn("end_date", lit(None).cast(DateType()))
            .withColumn("is_current", lit("Y"))
        )

    # ===============================
    # INCREMENTAL LOAD
    # ===============================
    active_df = existing_df.filter(col("is_current") == "Y")

    joined = incoming_df.alias("src").join(
        active_df.alias("tgt"),
        "route_id",
        "left"
    )

    # Change detection
    change_cond = None
    for c in BUSINESS_COLS:
        cond = col(f"src.{c}") != col(f"tgt.{c}")
        change_cond = cond if change_cond is None else (change_cond | cond)

    # Expire old records
    expired_df = (
        joined.filter(change_cond)
        .select("tgt.*")
        .withColumn("end_date", today)
        .withColumn("is_current", lit("N"))
    )

    # New versions + new routes
    new_df = (
        joined
        .filter(col("tgt.route_id").isNull() | change_cond)
        .select("src.*")
        .withColumn("start_date", today)
        .withColumn("end_date", lit(None).cast(DateType()))
        .withColumn("is_current", lit("Y"))
    )

    # Unchanged records
    unchanged_df = active_df.join(
        expired_df.select("route_id"),
        "route_id",
        "left_anti"
    )

    return unchanged_df.unionByName(expired_df).unionByName(new_df)
