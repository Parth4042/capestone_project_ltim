from comman.sparksession import create_spark
from comman.reader import (
    readRoutesRaw, readDistributionCenters,
    readEventsRaw, readShipmentsRaw, readSuppliersRaw
)
from jobs.routes_raw import clean_dcs
from jobs.distribution_center import clean_distribution_centers
from jobs.events_raw import clean_events_with_flags
from jobs.shipments_raw import clean_shipments
from jobs.suppliers_raw import clean_suppliers
from scd2.commscd import apply_scd2


def main():

    spark = create_spark("Capstone_project_grp4")

    # -------- READ --------
    routes_raw = readRoutesRaw(spark, "data/routes_raw.csv")
    distribution_center = readDistributionCenters(spark, "data/distribution_centers_raw.csv")
    events_raw = readEventsRaw(spark, "data/events_raw.csv")
    shipments_raw = readShipmentsRaw(spark, "data/shipments_raw.csv")
    suppliers_raw = readSuppliersRaw(spark, "data/suppliers_raw.csv")

    # -------- SILVER (CLEAN) --------
    routes_clean = clean_dcs(routes_raw)
    distribution_center_clean = clean_distribution_centers(distribution_center)
    events_raw_clean = clean_events_with_flags(events_raw)
    shipments_raw_clean = clean_shipments(shipments_raw)
    suppliers_raw_clean = clean_suppliers(suppliers_raw)

    # -------- GOLD (SCD-2) --------
    try:
        existing_routes_scd = spark.read.parquet("./gold/dim_routes_scd2")
    except:
        existing_routes_scd = None   # ✅ FIRST LOAD

    routes_scd2 = apply_scd2(routes_clean, existing_routes_scd)
    
    routes_scd2.show(5, truncate=False)

    # write_parquet(routes_scd2, "./gold/dim_routes_scd2")


if __name__ == "__main__":
    main()
