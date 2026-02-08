from pyspark.sql import SparkSession
import os
def create_spark(app_name):
   

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )
    return spark