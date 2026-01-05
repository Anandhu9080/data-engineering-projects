from pyspark.sql.functions import col, explode, current_timestamp, concat_ws
from src.core.spark_session import get_spark


def build_dim_task(bronze_path: str, silver_path: str):

    spark = get_spark("silver-dim-task")

    # 1. Read Bronze
    bronze_df = spark.read.parquet(bronze_path)

    # 2. Extract tasks (explode twice)
    task_df = (
        bronze_df
        .select(explode("employee.projects").alias("project"))
        .select(explode("project.tasks").alias("task"))
        .select(
            col("task.taskId").alias("task_id"),
            col("task.title").alias("task_title"),
            col("task.status").alias("status"),
            concat_ws(",", col("task.details.technologiesUsed")).alias("technologies_used"),
            col("task.details.expectedCompletion").alias("expected_completion")
        )
        .filter(col("task_id").isNotNull())
        .dropDuplicates(["task_id"])
        .withColumn("updated_ts", current_timestamp())
    )



    # 3. Write as CSV (overwrite for safe reruns)
    (
        task_df.write
        .mode("overwrite")
        .option("header", "true")
        .csv(silver_path)
    )
