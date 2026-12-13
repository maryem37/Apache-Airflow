from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner' : 'loonycorn'
}

def print_function():
    print("The simplest possible Python operator!")

with DAG(
    dag_id = 'execute_python_operators',
    description = 'Python operators in DAGs',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    catchup=False,
    tags = ['simple', 'python']
) as dag:

    python_task = PythonOperator(
        task_id = 'python_task',
        python_callable = print_function
    )