#####  task - Json data parsing  #####

## Overview

This task shows how raw nested JSON data can be converted into 
clean, structured tables.

The source data:
- is deeply nested JSON
- contains employees, projects, and tasks
- changes over time (task status, hours spent, completion dates)

This pipeline:
- preserves raw data safely
- organizes data into clear business tables
- keeps the latest state of work progress


## High-Level Pipeline Flow

Raw JSON Files
↓
Bronze Layer (Raw Storage)
↓
Silver Layer (Business Tables)


## Pipeline Layers 

### 1. Bronze Layer (Raw Data)

Purpose :-
- Store raw JSON exactly as received
- Avoid data loss
- Allow replay if needed

Key Points
- Append-only storage
- No business logic
- Raw structure preserved
- Metadata added (ingestion time, source file)

### 2. Silver Layer (Business Tables)

The Silver layer contains dimensions and one fact table

### Employee Dimension
Stores employee information:
- Employee ID
- Name
- Position
- Manager

#### Project Dimension
Stores project information:
- Project ID
- Project name
- Project start date

#### Task Dimension
Stores task information:
- Task ID
- Task name
- Technologies used
- Expected completion

### 3. Employee Task Fact Table (Accumulating Snapshot)

It's the core business table.

Tracks work progress over time.

It contains :-
- Task status (Pending / Completed)
- Hours spent
- Completion dates

Important Behavior :-
- One row represents one task for an employee in a project
- The row is updated as work progresses
- It always reflects the latest state


## Project Structure

project/
│
├── notebooks/
│ └── json_transformations.ipynb  # Used for schema exploration and modeling decisions
│ 
│
├── src/
│ ├── bronze/
│ │ └── ingest_employee.py   # Ingests raw JSON into Bronze layer
│ │
│ │
│ ├── silver/
│ │ ├── dim_employee.py
│ │ ├── dim_project.py
│ │ ├── dim_task.py
│ │ └── fact_employee_task.py # Builds accumulating snapshot fact table
│ │ 
│ │
│ └── core/
│ └── spark_session.py # Central Spark +  not needed now -> Delta configuration
│ 
│
├── run_bronze.py # Runs Bronze ingestion
│ 
│
├── run_silver.py # Runs all Silver transformations (dimensions + fact)
│ 
│
├── data/
│ └── sample.json # Sample input JSON file
│ 
│
└── README.md



## Requirements
- Python 3.10+
- Apache Spark 3.5.1
- Delta Lake 3.1.0 not needed now 