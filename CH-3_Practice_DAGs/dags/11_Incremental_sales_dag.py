import pendulum

from airflow.sdk import dag, task
from airflow.timetables.interval import DeltaDataIntervalTimetable
from datetime import timedelta


@dag(
    dag_id="incremental_sales_dag",
    start_date=pendulum.datetime(2026, 12, 24, tz="UTC"),
    schedule=DeltaDataIntervalTimetable(
        timedelta(days=1)
    ),
    catchup=True,
    max_active_runs=1
)
def incremental_sales_dag():

    @task.python
    def extract_incremental_data(
        data_interval_start,
        data_interval_end
    ):

        # Sample source data
        sales_data = [
            {"id": 101, "amount": 100, "updated_at": "2026-12-24"},
            {"id": 102, "amount": 200, "updated_at": "2026-12-25"},
            {"id": 103, "amount": 300, "updated_at": "2026-12-26"},
            {"id": 104, "amount": 400, "updated_at": "2026-12-27"}
        ]

        # Filter records for this DAG run
        incremental_data = [
            row for row in sales_data
            if data_interval_start.date()
            <= pendulum.parse(row["updated_at"]).date()
            < data_interval_end.date()
        ]

        print("Interval Start:", data_interval_start)
        print("Interval End:", data_interval_end)
        print("Incremental Records:", incremental_data)

        return incremental_data

    @task.python
    def load_incremental_data(records):

        for record in records:
            print("Loading record:", record)

        print("Total records processed:", len(records))

    # Task creation and dependency
    records = extract_incremental_data()
    load_incremental_data(records)


incremental_sales_dag()