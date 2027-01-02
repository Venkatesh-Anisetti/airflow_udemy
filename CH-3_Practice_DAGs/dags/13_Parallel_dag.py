from airflow.sdk import dag, task

@dag
def parallel_dag():

    # Start task
    @task.bash
    def bash_task():
        return "echo 'Dag started!'"

    # Data extraction tasks
    @task.python
    def fetch_api():
        data = {"type": "API", "data":["data1", "data2", "data3"]}
        return data

    @task.python
    def fetch_database():
        data = {"type": "Database", "data":["data4", "data5", "data6"]}
        return data

    @task.python
    def fetch_s3():
        data = {"type": "S3", "data":["data7", "data8", "data9"]}
        return data

    # Data processing task
    @task.python
    def process_data(api_data, db_data, s3_data):
        combined_data = {
            "API": api_data["data"],
            "Database": db_data["data"],
            "S3": s3_data["data"]
        }
        print("Combined Data:", combined_data)

    # Task instances and dependencies
    start = bash_task()
    api_data = fetch_api()
    db_data = fetch_database()
    s3_data = fetch_s3()

    process_task = process_data(api_data, db_data, s3_data)

    # Task dependencies
    start >> [api_data, db_data, s3_data] >> process_task

parallel_dag()