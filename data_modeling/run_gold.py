from src.gold.project_task_summary import project_task_summary

def main():
    project_task_summary(
        fact_path="silver/fact_employee_task",
        dim_employee_path="silver/dim_employee",
        dim_project_path="silver/dim_project",
        gold_path="gold/project_task_summary"
    )



if __name__ == "__main__":
    main()