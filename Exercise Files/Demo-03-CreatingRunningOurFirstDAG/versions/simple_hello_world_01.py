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
    schedule = None,
    catchup = False
)

task = BashOperator(
    task_id = 'hello_world_task',
    bash_command = 'echo Hello World!',
    dag = dag
)