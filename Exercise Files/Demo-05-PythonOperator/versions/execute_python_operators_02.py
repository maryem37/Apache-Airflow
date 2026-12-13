import time
from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner' : 'loonycorn'
}

def run_task_a():
    time.sleep(5)
    print("TASK A executed!")

def run_task_b():
    time.sleep(5)
    print("TASK B executed!")

def run_task_c():
    print("TASK C executed!")

def run_task_d():
    print("TASK D executed!")            

with DAG(
    dag_id = 'execute_python_operators',
    description = 'Python operators in DAGs',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    catchup=False,
    tags = ['dependencies', 'python']
) as dag:
    task_a = PythonOperator(
        task_id = 'task_a',
        python_callable = run_task_a
    )

    task_b = PythonOperator(
        task_id = 'task_b',
        python_callable = run_task_b
    )

    task_c = PythonOperator(
        task_id = 'task_c',
        python_callable = run_task_c
    )

    task_d = PythonOperator(
        task_id = 'task_d',
        python_callable = run_task_d
    )

    task_a >> [task_b, task_c]
    [task_b, task_c] >> task_d