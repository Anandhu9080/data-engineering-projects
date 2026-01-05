from pyspark.sql.functions import col, current_timestamp
from src.core.spark_session import get_spark


def build_dim_employee(bronze_path: str, silver_path: str):

    spark = get_spark("silver-dim-employee")

    # 1. Read Bronze
    bronze_df = spark.read.parquet(bronze_path)

    # 2. Select employee, department & manager attributes
    employee_df = (
        bronze_df
        .select(
            col("employee.id").alias("employee_id"),
            col("employee.name").alias("employee_name"),
            col("employee.position").alias("employee_position"),

            # Department
            col("employee.department.id").alias("department_id"),
            col("employee.department.name").alias("department_name"),

            # Manager
            col("employee.department.manager.id").alias("manager_id"),
            col("employee.department.manager.name").alias("manager_name"),
            col("employee.department.manager.contact.email").alias("manager_email"),
            col("employee.department.manager.contact.phone").alias("manager_phone"),
        )
        .filter(col("employee_id").isNotNull())
        .dropDuplicates(["employee_id"])
        # assuming employee attributes are stable (SCD-1)
        .withColumn("updated_ts", current_timestamp())
    )

    # 3. Write Silver as CSV
    (
        employee_df.write
        .mode("overwrite")
        .option("header", "true")
        .csv(silver_path)
    )
