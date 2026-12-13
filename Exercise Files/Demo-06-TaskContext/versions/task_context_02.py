from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner': 'loonycorn'
}

def explore_context(**context):
    logical_date = context['logical_date']
    data_interval_start = context['data_interval_start']
    data_interval_end = context['data_interval_end']
    dag_id = context['dag'].dag_id
    task_id = context['task'].task_id
    run_id = context['run_id']

    print(f"DAG ID:               {dag_id}")
    print(f"Task ID:              {task_id}")
    print(f"Run ID:               {run_id}")
    print(f"Logical date:         {logical_date}")
    print(f"Data interval start:  {data_interval_start}")
    print(f"Data interval end:    {data_interval_end}")

with DAG(
    dag_id='understanding_context',
    description='Exploring the Airflow context object',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    tags=['context', 'python']
) as dag:
    explore_task = PythonOperator(
        task_id='explore_context',
        python_callable=explore_context
    )