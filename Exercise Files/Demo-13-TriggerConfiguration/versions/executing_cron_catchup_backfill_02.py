from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from datetime import datetime
from random import choice

default_args = {
    'owner': 'loonycorn'
}

def choose_branch(data_interval_start, data_interval_end):
    print(f"Data interval start (UTC): {data_interval_start}")
    print(f"Data interval end (UTC):   {data_interval_end}")

    start_ist = data_interval_start.in_timezone("Asia/Kolkata")
    end_ist = data_interval_end.in_timezone("Asia/Kolkata")

    print(f"Data interval start (IST): {start_ist}")
    print(f"Data interval end (IST):   {end_ist}")

    print(f"Fetching records from {start_ist.strftime('%d %b %Y %H:%M')} "
          f"to {end_ist.strftime('%d %b %Y %H:%M')} IST")

    print(f"Processing {(data_interval_end - data_interval_start).days} day(s) of data")

    if choice([True, False]):
        print("Randomly selected -> routing to taskC")
        return 'taskC'
    else:
        print("Randomly selected -> routing to taskE")
        return 'taskE'


def task_c(logical_date):
    print("TASK C executed!")


with DAG(
    dag_id='cron_catchup_backfill',
    description='Using Crons, Catchup and Backfill',
    default_args=default_args,
    start_date=datetime(2026, 4, 5),
    schedule = '0 */12 * * 6,0',
    catchup=False,
    tags=["demo", "cron", "catchup", "logical-date"],
) as dag:

    taskA = BashOperator(
        task_id='taskA',
        bash_command='echo TASK A has executed!'
    )
    taskBranch = BranchPythonOperator(
        task_id="taskBranch",
        python_callable=choose_branch
    )
    taskC = PythonOperator(
        task_id='taskC',
        python_callable=task_c
    )
    taskD = BashOperator(
        task_id='taskD',
        bash_command='echo TASK D has executed!'
    )
    taskE = EmptyOperator(
        task_id='taskE',
    )

    taskA >> taskBranch
    taskBranch >> [taskC, taskE]
    taskC >> taskD