from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

@dag(dag_id = "bash_dag")
def bash_dag():

    # Defining task in modern way
    @task.bash
    def task_1():
        return "echo 'Hello World!'"

    # Defining in traditional approach
    second_task = BashOperator(
        task_id = "second_task",
        bash_command= "echo 'Hello Venkatesh!'"
    )

    first_task = task_1()
    first_task >> second_task

bash_dag()
