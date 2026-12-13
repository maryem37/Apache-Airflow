from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from datetime import datetime
from random import choice

default_args = {
    'owner': 'loonycorn'
}

def choose_branch(dag_run):
    config = dag_run.conf
    print(f"Configuration received: {config}")

    region = config.get('region', None)
    print(f"Region: {region}")

    if region == 'north':
        print("North region detected -> routing to taskC")
        return 'taskC'
    elif region == 'south':
        print("South region detected-> routing to taskE")
        return 'taskE'
    else:
        print(f"Unknown or missing region '{region}' → routing to taskE by default")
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