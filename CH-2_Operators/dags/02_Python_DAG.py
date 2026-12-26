from airflow.sdk import dag, task
from airflow.providers.standard.operators.python import PythonOperator

def task_1():
    print("Hello World!")

def task_2():
    print("Hello Venkatesh!")

@dag(dag_id = "python_dag")
def python_dag():

    @task.python
    def task_1():
        print("Hello World!")

    second_task = PythonOperator(
        task_id = "second_task",
        python_callable = task_2
    )

    fisrst_task = task_1()
    fisrst_task >> second_task

dag_instance = python_dag()