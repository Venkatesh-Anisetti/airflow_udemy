from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator


@dag
def xcom_manual():

    @task.python
    def fetch_data(ti):
        # Stimulating data fetching from an API
        data = {"name": "Venkatesh", "age": 25, "city": "Bangalore"}
        print("Fetching data from API")
        ti.xcom_push(key = "api_data", value = data)
        # Here "api_data" is the key which we are using to push the data into XCom
        # We can define any key name we want to use for pushing the data into XCom

    @task.python
    def process_data(ti):
        # Stimulating data processing
        api_data = ti.xcom_pull(key = "api_data", task_ids = "fetch_data")
        print("Processing data")
        user_name = api_data["name"]
        user_age = api_data["age"]
        user_city = api_data["city"]
        print(f"User Name: {user_name}\nAge: {user_age}\nCity: {user_city}")

    bash_task = BashOperator(
        task_id = "bash_task",
        bash_command = "echo 'This is a Bash task!'"
    )

    # Creating the task instances in the DAG
    fetch_task = fetch_data()
    process_task = process_data()

    # Defining the order of execution of the tasks in the DAG
    fetch_task >> process_task >> bash_task 

xcom_manual()