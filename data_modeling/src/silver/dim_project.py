from pyspark.sql.functions import col, explode, current_timestamp
from src.core.spark_session import get_spark


def build_dim_project(bronze_path: str, silver_path: str):

    spark = get_spark("silver-dim-project")

    # 1. Read Bronze
    bronze_df = spark.read.parquet(bronze_path)

    # 2. Extract projects
    project_df = (
        bronze_df
        .select(explode("employee.projects").alias("project"))
        .select(
            col("project.projectId").alias("project_id"),
            col("project.projectName").alias("project_name"),
            col("project.startDate").alias("start_date")
        )
        .filter(col("project_id").isNotNull())
        .dropDuplicates(["project_id"])
        # Assuming project attributes are stable
        .withColumn("updated_ts", current_timestamp())
    )

    # 3. Write Silver as CSV (overwrite for safe reruns)
    (
        project_df.write
        .mode("overwrite")
        .option("header", "true")
        .csv(silver_path)
    )
