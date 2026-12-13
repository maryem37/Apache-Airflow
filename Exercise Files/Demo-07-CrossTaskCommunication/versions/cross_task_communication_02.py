from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner' : 'loonycorn'
}

def increment_by_1(counter, ti):
    print(f"Count {counter}!")

    ti.xcom_push(key='incremented_counter', value=counter + 1)


def multiply_by_100(counter, ti):
    print(f"Count {counter}!")

    ti.xcom_push(key='multiplied_counter', value=counter * 100)


with DAG(
    dag_id = 'cross_task_communication',
    description = 'Cross-task communication with XCom',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = None,
    tags = ['xcom', 'python']
) as dag:
    task_a = PythonOperator(
        task_id = 'increment_by_1',
        python_callable = increment_by_1,
        op_kwargs={'counter': 100}
    )

    task_b = PythonOperator(
        task_id = 'multiply_by_100',
        python_callable = multiply_by_100,
        op_kwargs={'counter': 9}
    )


    [task_a, task_b]