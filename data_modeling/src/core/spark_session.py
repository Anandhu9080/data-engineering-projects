from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[10]")
        .config("spark.driver.memory", "6g")
        .getOrCreate()
    )
    return spark
