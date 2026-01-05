from src.core.spark_session import get_spark


def project_task_summary(
    fact_path: str,
    dim_employee_path: str,
    dim_project_path: str,
    gold_path: str
):
    spark = get_spark("gold-project-task-summary")


    # 1  Reading Silver tables (CSV)
    fact_df = spark.read.option("header", "true").csv(fact_path)
    dim_employee_df = spark.read.option("header", "true").csv(dim_employee_path)
    dim_project_df = spark.read.option("header", "true").csv(dim_project_path)


    # 2. Registering temp views

    fact_df.createOrReplaceTempView("fact_employee_task")
    dim_employee_df.createOrReplaceTempView("dim_employee")
    dim_project_df.createOrReplaceTempView("dim_project")


    # 3 Gold SQL

    gold_df = spark.sql("""
        WITH completed_tasks AS (
            SELECT
                employee_id,
                project_id,
                task_id,
                hours_spent,
                completion_date
            FROM fact_employee_task
            WHERE status = 'Completed'
        ),

        project_stats AS (
            SELECT
                project_id,
                COUNT(*) AS total_tasks,
                SUM(CASE WHEN status = 'Completed' THEN 1 ELSE 0 END) AS completed_tasks
            FROM fact_employee_task
            GROUP BY project_id
        )

        SELECT
            -- Project info
            p.project_id,
            p.project_name,

            -- Manager details
            e.manager_name,
            e.manager_email,
            e.manager_phone,

            -- Employee details
            e.employee_name,
            e.employee_position,
            e.department_name,

            -- Task details
            c.task_id,
            c.hours_spent,
            c.completion_date,

            -- Project completion flag
            CASE
                WHEN ps.total_tasks = ps.completed_tasks THEN true
                ELSE false
            END AS is_project_completed

        FROM completed_tasks c
        JOIN dim_project p
            ON c.project_id = p.project_id
        JOIN dim_employee e
            ON c.employee_id = e.employee_id
        JOIN project_stats ps
            ON c.project_id = ps.project_id
    """)


    # 4 Writing to Gold table

    (
        gold_df.write
        .mode("overwrite")
        .option("header", "true")
        .csv(gold_path)
    )
