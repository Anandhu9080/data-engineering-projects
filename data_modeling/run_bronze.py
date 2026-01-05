from src.bronze.ingest_employee import ingest_employee_bronze

if __name__ == "__main__":

    ingest_employee_bronze(
        input_path=r"D:\data_modeling\data\employees_100KB.json",
        output_path="bronze/employee_raw"
    )

