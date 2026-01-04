# 📘 Airflow Data Workflows Project

This project demonstrates an **end-to-end data pipeline** using **Apache Airflow**, **PostgreSQL**, and **Docker**.  
It covers ingestion, transformation, conditional workflows, file generation, notifications, and **unit testing of DAGs**.

---

## Tech Stack

- Apache Airflow 2.8.0  
- PostgreSQL 13  
- Python 3.8  
- Docker & Docker Compose  
- Pandas  
- SQLAlchemy  
- Pytest (DAG unit testing)

---

## Project Structure

```
airflow-data-workflows/
│
├── dags/
│   ├── dag1_csv_to_postgres.py
│   ├── dag2_data_transformation.py
│   ├── dag3_postgres_to_parquet.py
│   ├── dag4_conditional_workflow.py
│   └── dag5_notification_workflow.py
│
├── data/
│   ├── input/
│   └── output/
│
├── tests/
│   ├── test_dag1.py
│   ├── test_dag2.py
│   └── test_utils.py
│
├── docker-compose.yml
└── README.md
```

---

## DAG Overview

### **DAG 1: CSV → PostgreSQL Ingestion**
**File:** `dag1_csv_to_postgres.py`

- Creates `raw_employee_data` table if not exists
- Truncates table to ensure idempotency
- Loads CSV data into PostgreSQL
- Safe to re-run without duplication

---

### **DAG 2: PostgreSQL Data Transformation**
**File:** `dag2_data_transformation.py`

- Reads data from `raw_employee_data`
- Applies transformations:
  - full_info (name + city)
  - age_group
  - salary_category
  - year_joined
- Writes results into `employees_transformed`

---

### **DAG 3: PostgreSQL → Parquet Export**
**File:** `dag3_postgres_to_parquet.py`

- Checks if transformed table has data
- Exports data to Parquet files
- Saves output in `data/output/`
- Validates generated Parquet file

---

### **DAG 4: Conditional Workflow**
**File:** `dag4_conditional_workflow.py`

- Uses `BranchPythonOperator`
- Executes different paths based on the day:
  - Weekday processing
  - End-of-week summary
  - Weekend maintenance
- Skipped tasks indicate correct branching behavior

---

### **DAG 5: Notification Workflow**
**File:** `dag5_notification_workflow.py`

- Demonstrates success and failure notifications
- Uses trigger rules to control execution
- Avoids unnecessary notifications

---

## DAG Unit Testing (Bonus Marks)

DAG tests are written using **pytest** and **Airflow DagBag**.

### Test Coverage

- DAGs load without errors
- DAG IDs are unique
- Correct number of tasks
- Task dependencies are valid
- No import errors across DAGs

### Test Files

- `tests/test_dag1.py`
- `tests/test_dag2.py`
- `tests/test_utils.py`

### Run Tests

```bash
pytest tests/
```

All tests should pass successfully.

---

## How to Run the Project

### 1 Start Containers

```bash
docker-compose up -d
```

### 2️ Initialize Airflow Database

```bash
docker-compose run --rm airflow-init airflow db migrate
```

### 3️ Access Airflow UI

- URL: http://localhost:8080  
- Username: airflow  
- Password: airflow

---

## PostgreSQL Access

```bash
docker exec -it airflow_postgres psql -U airflow_user -d airflow_db
```

Useful commands:

```sql
\dt
SELECT * FROM raw_employee_data;
SELECT * FROM employees_transformed;
```

---

## Key Features Demonstrated

- DAG dependencies and sequencing
- Idempotent data ingestion
- PostgreSQL integration using Airflow Hooks
- Data transformation pipelines
- Conditional branching workflows
- Parquet file generation
- Notification handling
- Dockerized Airflow setup
- DAG unit testing with Pytest

---

## Notes

- Multiple green runs are expected for manual DAG triggers
- Skipped tasks in conditional DAGs indicate correct logic
- Multiple Parquet files may exist for different execution dates

---

## Conclusion

This project showcases a **production-style Apache Airflow pipeline** with:
- Modular DAG design
- Reliable data processing
- Testing and validation
- Scalable architecture



