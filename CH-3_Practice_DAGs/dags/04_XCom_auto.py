# This DAG demonstrates the use of XComs in Airflow to pass data between tasks. 
# It consists of three tasks: fetching data from an API, processing that data, and executing a Bash command.
# To supply the data from the fetch_data task to the process_data task, we use XComs.
# xcom_auto() - We pass the value returned by the fetch_data task to the process_data task as a parameter.


from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

@dag
def xcom_auto():

    @task.bash
    def fetch_data():
        # Stimulating data fetching from an API
        data = {"name": "Venkatesh", "age": 25, "city": "Bangalore"}
        print("Fetching data from API")
        return data

    @task.bash
     
    def process_data(api_data):     # api_data is the parameter which will receive the data from the fetch_data task
    # def process_data(api_data:dict):
    # # Here we can define the type of the parameter which we are receiving from the fetch_data task.

        # Stimulating data processing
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
    process_task = process_data(fetch_task)

    # Defining the order of execution of the tasks in the DAG
    fetch_task >> process_task >> bash_task