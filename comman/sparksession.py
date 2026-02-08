from pyspark.sql import SparkSession

def create_spark(app_name="DC"):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )
    return spark
