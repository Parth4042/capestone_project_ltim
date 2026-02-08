from pyspark.sql.types import *
from pyspark.sql.functions import *

def readRoutesRaw(spark, path):
    route_schema = StructType([
    StructField("route_id", StringType(), True),
    StructField("origin_city", StringType(), True),
    StructField("origin_state", StringType(), True),
    StructField("destination_city", StringType(), True),
    StructField("destination_state", StringType(), True),
    StructField("distance_km", StringType(), True),
    StructField("expected_transit_days", StringType(), True),
    StructField("route_type", StringType(), True),
    StructField("is_active", StringType(), True),
    StructField("last_updated", StringType(), True)
    ])
    return (spark.read.csv(path , header = True , schema = route_schema))


def readDistributionCenters(spark , path):
    dc_schema = StructType([
    StructField("dc_id", StringType(), True),
    StructField("dc_name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("capacity", StringType(), True),
    StructField("manager", StringType(), True),
    StructField("last_updated", StringType(), True)
    ])
    return(spark.read.csv(path , header = True , schema = dc_schema ))


def readEventsRaw(spark , path):
    event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("shipment_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_city", StringType(), True),
    StructField("event_state", StringType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("delay_reason", StringType(), True),
    StructField("reported_by", StringType(), True)
    ])
    return(spark.read.csv(path, schema = event_schema , header = True))

def readShipmentsRaw(spark , path):
    shipment_schema = StructType([
    StructField("shipment_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("supplier_id", StringType(), True),
    StructField("dc_id", StringType(), True),
    StructField("route_id", StringType(), True),
    StructField("ship_date", StringType(), True),
    StructField("expected_delivery_date", StringType(), True),
    StructField("actual_delivery_date", StringType(), True),
    StructField("shipment_status", StringType(), True),
    StructField("created_at", StringType(), True)
    ])
    return(spark.read.csv(path, header = True, schema = shipment_schema))

def readSuppliersRaw(spark , path):
    supplier_schema = StructType([
    StructField("supplier_id", StringType(), True),
    StructField("supplier_name", StringType(), True),
    StructField("contact_email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("rating", StringType(), True),
    StructField("region", StringType(), True),
    StructField("last_updated", StringType(), True)
    ])

    return(spark.read.csv(path, header = True , schema = supplier_schema))