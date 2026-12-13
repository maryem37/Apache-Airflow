from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
    'owner' : 'loonycorn',
}

dag = DAG(
    dag_id='hello_world',
    description = 'Our first "Hello World" DAG!',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    tags = ['beginner', 'bash', 'hello world'],
    catchup = False
)

task = BashOperator(
    task_id = 'hello_world_task',
    bash_command = 'echo Hello World once again!',
    dag = dag
)
