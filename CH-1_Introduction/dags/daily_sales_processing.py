# Example dag from copilot
# Writing DAG:daily_sales_processing using old code instead of decorators

# Import the DAG
from airflow import DAG

# Import PythonOperator
from airflow.providers.standard.operators.python import PythonOperator

# Import datetime for scheduling
from datetime import datetime

# Define the functions we wanted to execute.
# Here I wanted to extract_sales_data

def extract_sales_data():
    sales = [100, 150, 200]
    print("Extracting sales data")
    return sales

def calculate_sales_data(ti):
    sales_data = ti.xcom_pull(task_ids = "extract_sales_data")
    print("Calculating sales data")
    return sum(sales_data)

def display_sales_summary(ti):
    cal_sales_data = ti.xcom_pull(task_ids = "calculate_sales_data")
    print("Total sales: ", cal_sales_data)
    if cal_sales_data > 500:
        print("Sales Target Achieved")
    else:
        print("Sales Target Not Achieved")

# Creating DAG
with DAG(
    dag_id= "daily_sales_processing",
    schedule=None,
    catchup=False,
    start_date=datetime(2026,12,25) # datetime should be an object not as string like "2025-12-25"
) as dag:

    # Defining Task 1
    extract_task = PythonOperator(
        task_id = "extract_sales_data",
        python_callable = extract_sales_data
    )

    # Defining Task 2
    calculate_task = PythonOperator(
        task_id = "calculate_sales_data",
        python_callable=calculate_sales_data
        )

    # Defining Task 3
    sales_summary_task = PythonOperator(
        task_id = "display_sales_summary",
        python_callable = display_sales_summary
    )

    t1 = extract_task
    t2 = calculate_task
    t3 = sales_summary_task

    t1 >> t2 >> t3

