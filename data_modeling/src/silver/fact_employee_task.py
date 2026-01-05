from pyspark.sql.functions import col, explode, current_timestamp
from src.core.spark_session import get_spark


def build_fact_employee_task(bronze_path: str, silver_path: str):

    spark = get_spark("silver-fact-employee-project-task")

    # 1. Read Bronze
    bronze_df = spark.read.parquet(bronze_path)

    # 2. Explode to get FACT grain
    fact_df = (
        bronze_df
        .select(
            col("employee.id").alias("employee_id"),
            explode("employee.projects").alias("project")
        )
        .select(
            col("employee_id"),
            col("project.projectId").alias("project_id"),
            explode("project.tasks").alias("task")
        )
        .select(
            col("employee_id"),
            col("project_id"),
            col("task.taskId").alias("task_id"),

            # FACT lifecycle / measurable columns
            col("task.status").alias("status"),
            col("task.details.hoursSpent").alias("hours_spent"),
            col("task.details.expectedCompletion").alias("expected_completion"),
            col("task.details.completionDate").alias("completion_date"),

            current_timestamp().alias("updated_ts")
        )
        .filter(
            col("employee_id").isNotNull() &
            col("project_id").isNotNull() &
            col("task_id").isNotNull()
        )
    )

    # 3. Write FACT as CSV (overwrite = latest snapshot)
    (
        fact_df.write
        .mode("overwrite")
        .option("header", "true")
        .csv(silver_path)
    )
