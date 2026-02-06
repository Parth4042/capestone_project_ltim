from pyspark.sql import SparkSession
from tmsshipment import readAndCleanShipments
from tmsshipmentevents import readAndCleanEvents, buildEventSummary
from erpsupliers import readAndCleanSuppliers
from erpspliersla import readAndCleanSupplierSla
from wmsdispatch import readAndCleanDispatch
from wmsinventory import readAndCleanInventory
from routemaster import readAndCleanRoutes

def createSpark():
    return (
        SparkSession.builder
        .appName("supply_chain_pipeline_debug")
        .master("local[*]")
        .getOrCreate()
    )

def main():

    spark = createSpark()
    shipment_path = "../data/tms_shipments.csv"
    events_path = "../data/tms_shipment_events.csv"
    supplier_path = "../data/erp_suppliers.csv"
    sla_path = "../data/erp_supplier_sla.csv"
    dispatch_path = "../data/wms_dispatch.csv"
    inventory_path = "../data/wms_inventory.csv"
    route_path = "../data/route_master.csv"

    # -------- STEP 1: CLEAN SHIPMENTS --------
    clean_shipments_df = readAndCleanShipments(spark, shipment_path)
    print("\n===== CLEAN SHIPMENTS =====")
    clean_shipments_df.show(truncate=False)

    # -------- STEP 2: CLEAN EVENTS + SUMMARY --------
    clean_events_df = readAndCleanEvents(spark, events_path)
    print("\n===== CLEAN EVENTS =====")
    clean_events_df.show(truncate=False)

    events_summary_df = buildEventSummary(clean_events_df)
    print("\n===== EVENTS SUMMARY =====")
    events_summary_df.show(truncate=False)

    # -------- STEP 3: CLEAN SUPPLIERS (SCD-2) --------
    supplier_scd_df = readAndCleanSuppliers(spark, supplier_path)
    print("\n===== CLEAN SUPPLIERS (SCD-2) =====")
    supplier_scd_df.show(truncate=False)

    # -------- STEP 4: CLEAN SUPPLIER SLA --------
    supplier_sla_df = readAndCleanSupplierSla(
        spark,
        sla_path,
        supplier_scd_df
    )


    print("\n===== CLEAN SUPPLIER SLA =====")
    supplier_sla_df.show(truncate=False)

    # -------- STEP 5: CLEAN DISPATCH --------
    dispatch_df = readAndCleanDispatch(
        spark,
        dispatch_path,
        clean_shipments_df
    )
    print("\n===== CLEAN DISPATCH =====")
    dispatch_df.show(truncate=False)

    # -------- STEP 6: CLEAN INVENTORY --------
    inventory_df = readAndCleanInventory(
        spark,
        inventory_path
    )
    print("\n===== CLEAN INVENTORY =====")
    inventory_df.show(truncate=False)

    # -------- STEP 7: CLEAN ROUTES --------
    route_df = readAndCleanRoutes(
        spark,
        route_path
    )
    print("\n===== CLEAN ROUTES =====")
    route_df.show(truncate=False)

    print("\n✅ Pipeline executed successfully (DATA DISPLAY ONLY)")


# ---------------- ENTRY POINT ----------------
if __name__ == "__main__":
    main()
