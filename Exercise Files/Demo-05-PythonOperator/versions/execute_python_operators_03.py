import time
from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner' : 'loonycorn'
}

def greet_hello(name):
    print(f"Hello, {name}!")

def greet_hello_with_city(name, city):
    print(f"Hello, {name} from {city}!")

with DAG(
    dag_id = 'execute_python_operators',
    description = 'Python operators in DAGs with parameters',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    catchup=False,
    tags = ['parameters', 'python']
) as dag:
    task_a = PythonOperator(
        task_id = 'greet_hello',
        python_callable = greet_hello,
        op_kwargs={'name': 'Desmond'}
    )

    task_b = PythonOperator(
        task_id = 'greet_hello_with_city',
        python_callable = greet_hello_with_city,
        op_kwargs={'name': 'Louise', 'city': 'Seattle'}
    )


    task_a >> task_b