from airflow.sdk import dag, task, task_group

@dag
def task_group_dag():

    # Start task
    @task.bash
    def bash_task():
        return "echo 'Dag started!'"

    @task_group
    def data_extraction_group():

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

        # Define the task group dependencies
        fetch_api_task = fetch_api()
        fetch_database_task = fetch_database()
        fetch_s3_task = fetch_s3()

    # Data processing task
    @task.python
    def process_data(ti):
        api_data = ti.xcom_pull(task_ids='data_extraction_group.fetch_api',key='return_value')
        db_data = ti.xcom_pull(task_ids = 'data_extraction_group.fetch_database',key='return_value')
        s3_data = ti.xcom_pull(task_ids = 'data_extraction_group.fetch_s3',key='return_value')

        combined_data = api_data["data"] + db_data["data"] + s3_data["data"]

        print("api_data:", api_data)
        print("db_data:", db_data)
        print("s3_data:", s3_data)

    # Branching task to decide which load task to execute based on the data fetched
    @task.branch
    def load_data_branch(ti):
        api_data = ti.xcom_pull(task_ids='fetch_api',key='return_value')
        db_data = ti.xcom_pull(task_ids = 'fetch_database',key='return_value')
        s3_data = ti.xcom_pull(task_ids = 'fetch_s3',key='return_value')
    
        # Condition to decide which load task to execute based on the data fetched
        if api_data and db_data and s3_data:
            return "s3_load"   
        else:
            return "glue_load"
        
        # s3 and glue_load are the function names of the tasks which we want to execute next. 
        # The branch operator will execute only one of the tasks based on the condition defined in the function.

    # Data loading tasks
    @task.python
    def s3_load(ti):
        data_to_load = ti.xcom_pull(task_ids='process_data',key='return_value')
        print("Loading data to S3")

    @task.python
    def glue_load(ti):
        data_to_load = ti.xcom_pull(task_ids='process_data',key='return_value')
        print("Loading data to Glue")


    # Task instances and dependencies
    start = bash_task()
    data_extraction = data_extraction_group()
    process_task = process_data()
    branch_task = load_data_branch()
    s3_load_task = s3_load()
    glue_load_task = glue_load()

    # Task dependencies
    start >> data_extraction >> process_task >> branch_task >> [s3_load_task, glue_load_task]

task_group_dag()