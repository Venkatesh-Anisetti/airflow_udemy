from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator

from datetime import datetime
import pendulum
# Importing the EventsTimetable class from the airflow.timetables.events module
from airflow.timetables.events import EventsTimetable

# Creating evnts object with the list of events to trigger the DAG

events_list_obj = EventsTimetable(event_dates = 
                                  [
                                      datetime(year = 2026, month = 12, day = 15),
                                      datetime(year = 2027, month = 1, day = 26),
                                      datetime(year = 2027, month = 2, day = 20),
                                      ])
# Now we can use this events_list_obj to schedule the DAG to run on the specified dates.

@dag(  
        start_date = datetime(year = 2026, month = 12, day = 15),
        # Run the job every 5 days after the last successful run
        schedule = events_list_obj, 
        # We can also directly pass the list of events to the schedule parameter instead of creating an object
        catchup = True 
        # Will run the job for all the missed intervals since the start date
)
def special_events_dag():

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

special_events_dag()
