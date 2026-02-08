from comman.sparksession import create_spark
from comman.reader import readRoutesRaw,readDistributionCenters,readEventsRaw,readShipmentsRaw,readSuppliersRaw
from comman.writer import write_parquet   # assuming parquet writer
from jobs.routes_raw import clean_dcs
from jobs.distribution_center import clean_distribution_centers
from jobs.events_raw import clean_events_with_flags
from jobs.shipments_raw import clean_shipments
from jobs.suppliers_raw import clean_suppliers
from scd.incrementalScd2 import incremental_scd2


def main():

    spark = create_spark("Routes Incremental SCD2 Job")

    routes_raw = readRoutesRaw(spark,"data/routes_raw.csv")
    distribution_center = readDistributionCenters(spark , 'data/distribution_centers_raw.csv')
    events_raw = readEventsRaw(spark, 'data/events_raw.csv')
    shipments_raw = readShipmentsRaw(spark , 'data/shipments_raw.csv')
    suppliers_raw = readSuppliersRaw(spark, 'data/suppliers_raw.csv')

    routes_clean = clean_dcs(routes_raw)
    distribution_center_clean = clean_distribution_centers(distribution_center)
    events_raw_clean = clean_events_with_flags(events_raw)
    shipments_raw_clean = clean_shipments(shipments_raw)
    suppliers_raw_clean = clean_suppliers(suppliers_raw)
    
    # # -------------------------------
    # # Incremental + SCD2 (stateful)
    # # -------------------------------
    # final_routes = incremental_scd2(
    #     routes_clean,
    #     spark,
    #     "warehouse/routes_scd2"
    # )

    
    # routes_clean.write.mode("overwrite").parquet(
    #     "warehouse/routes_scd2"
    # )

  
    routes_clean.show(5 , truncate=False)
    distribution_center_clean.show(5)
    events_raw_clean.show(5)
    shipments_raw_clean.show(5)
    suppliers_raw_clean.show(5)

    # write_parquet(routes_clean,'./silver')
    # write_parquet(distribution_center_clean,'./silver')
    # write_parquet(events_raw_clean,'./silver')
    # write_parquet(shipments_raw_clean,'./silver')
    # write_parquet(suppliers_raw_clean,'./silver')


if __name__ == "__main__":
    main()
