from src.silver.dim_employee import build_dim_employee
from src.silver.dim_project import build_dim_project
from src.silver.dim_task import build_dim_task
from src.silver.fact_employee_task import build_fact_employee_task


BRONZE_PATH = "bronze/employee_raw"
SILVER_BASE = "silver"


def main():

    build_dim_employee(
        bronze_path=BRONZE_PATH,
        silver_path=f"{SILVER_BASE}/dim_employee"
    )

    build_dim_project(
        bronze_path=BRONZE_PATH,
        silver_path=f"{SILVER_BASE}/dim_project"
    )

    build_dim_task(
        bronze_path=BRONZE_PATH,
        silver_path=f"{SILVER_BASE}/dim_task"
    )


    build_fact_employee_task(
        bronze_path=BRONZE_PATH,
        silver_path=f"{SILVER_BASE}/fact_employee_task"
    )


if __name__ == "__main__":
    main()
