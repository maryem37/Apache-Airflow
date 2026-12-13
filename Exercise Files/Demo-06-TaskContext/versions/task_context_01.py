from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner': 'loonycorn'
}

def explore_context(**context):
    print("CONTEXT KEYS:")
    for key in context.keys():
        print(f"  {key}")
    print("END")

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