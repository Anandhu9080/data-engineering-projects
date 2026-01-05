from pyspark.sql.functions import current_timestamp, input_file_name
from src.core.spark_session import get_spark
from src.schemas.employees_schema import EMPLOYEE_EVENT_SCHEMA


def ingest_employee_bronze(input_path: str, output_path: str):

    spark = get_spark("bronze-ingest-employee")

    employee_df = (
        spark.read
        .schema(EMPLOYEE_EVENT_SCHEMA)
        .option("mode", "PERMISSIVE") # default mode
        .option("multiline", "true")
        .json(input_path)
        .withColumn("ingestion_ts", current_timestamp())
        .withColumn("source_file", input_file_name())
    )

    (
        employee_df.write
        .mode("append")
        .parquet(output_path)
    )

