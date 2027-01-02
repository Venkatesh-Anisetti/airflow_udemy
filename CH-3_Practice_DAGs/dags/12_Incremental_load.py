from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

import pendulum
from pendulum import datetime
from airflow.timetables.interval import CronDataIntervalTimetable

@dag(
    start_date = pendulum.datetime(year = 2026, month = 12, day = 15, tz = "UTC"),
    schedule = CronDataIntervalTimetable("0 0 * * *", timezone = "UTC"),
    catchup = True
)
def incremental_load_dag():

    @task.python
    def extract_data(**kwargs):
        from_date = kwargs['data_interval_start']
        to_date = kwargs['data_interval_end']

        print(f"Extracting data from {from_date} to {to_date}")

    @task.bash
    def load_data():
        return """
                echo "Data loaded from {{data_interval_start}} to {{data_interval_end}}"
                """
    excract_task = extract_data()
    load_task = load_data()
    excract_task >> load_task

incremental_load_dag()