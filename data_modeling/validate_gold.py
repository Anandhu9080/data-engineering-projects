from src.core.spark_session import get_spark
from pyspark.sql.functions import col
spark = get_spark("gold-terminal-validation")
print("READING GOLD TABLE")
gold_df = spark.read.option("header", "true").csv("gold/project_task_summary")

print("Schema")
gold_df.printSchema()

print("Sample show ")
gold_df.show(10, truncate=False)

print("Row count")
print(gold_df.count())


print("REQUIRED COLUMNS")
required_columns = [
    "project_id",
    "project_name",
    "manager_name",
    "manager_email",
    "manager_phone",
    "employee_name",
    "employee_position",
    "department_name",
    "task_id",
    "hours_spent",
    "completion_date",
    "is_project_completed"
]



missing = [c for c in required_columns if c not in gold_df.columns]
if missing:
    print(" Missing columns:", missing)
else:
    print(" All required columns present")


print("CHECKING COMPLETED TASKS ONLY")

invalid_tasks = gold_df.filter(col("completion_date").isNull()).count()

print("Rows with NULL completion_date:", invalid_tasks)


print("CHECKING DUPLICATES (GRAIN)")

duplicates = (
    gold_df
    .groupBy("project_id", "task_id", "employee_name")
    .count()
    .filter("count > 1")
)

dup_count = duplicates.count()
print("Duplicate rows:", dup_count)

if dup_count > 0:
    duplicates.show(truncate=False)

# 4. Project completion

print("PROJECT COMPLETION CHECK")

gold_df.select(
    "project_id",
    "is_project_completed"
).distinct().show(truncate=False)