from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

from datetime import datetime

import pendulum

from airflow.timetables.trigger import DeltaTriggerTimetable


@dag(  
        start_date = datetime(year = 2026, month = 12, day = 15),
        # Run the job every 5 days after the last successful run
        schedule = DeltaTriggerTimetable(delta = pendulum.duration(days = 5)), 
        catchup = True # Will run the job for all the missed intervals since the start date
)
def schedule_delta_trigger():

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

schedule_delta_trigger()
