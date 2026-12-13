from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from datetime import datetime
from random import choice

default_args = {
    'owner': 'loonycorn'
}

def choose_branch():
    return choice([True, False])

def branch(ti):
    if ti.xcom_pull(task_ids='taskChoose'):
        return 'taskC'
    else:
        return 'taskE'

def task_c():
    print("TASK C executed!")

with DAG(
    dag_id='cron_catchup_backfill',
    description='Using Crons, Catchup and Backfill',
    default_args=default_args,
    start_date=datetime(2026, 4, 5),
    schedule = '0 */12 * * 6,0',
    catchup=True,
    tags=['demo', 'cron', 'catchup']
) as dag:

    taskA = BashOperator(
        task_id='taskA',
        bash_command='echo TASK A has executed!'
    )
    taskChoose = PythonOperator(
        task_id='taskChoose',
        python_callable=choose_branch
    )
    taskBranch = BranchPythonOperator(
        task_id='taskBranch',
        python_callable=branch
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

    taskA >> taskChoose >> taskBranch
    taskBranch >> [taskC, taskE]
    taskC >> taskD