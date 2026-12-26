# from airflow import dag, task  # This will also works the same
from airflow.sdk import dag, task

@dag(dag_id = "first_dag")
def first_dag():

    # @task.Operator; Such as @task.bash (If using bash operator), by default python operator
    @task(task_id = "task1")   # Here it means @task.python
    def task1():
        print("This is task1")

    @task(task_id = "task2")
    def task2():
        print("This is task2")

    @task(task_id = "task3")
    def task3():
        print("This is task3")

    # Define task dependencies; For that we have to create task instances
    t1 = task1()
    t2 = task2()
    t3 = task3()

    t1 >> t2 >> t3 # This means t1 will run before t2

# Now to run the DAG we have to create a dag instance
first_dag_instance = first_dag()