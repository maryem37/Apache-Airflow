from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
   'owner' : 'loonycorn'
}

with DAG(
    dag_id = 'executing_multiple_tasks',
    description = 'DAG with multiple tasks and dependencies',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@once',
    catchup = False
) as dag:

    task_a = BashOperator(
        task_id = 'task_a',
        bash_command = 'echo TASK A has executed!'
    )

    task_b = BashOperator(
        task_id = 'task_b',
        bash_command = 'echo TASK B has executed!'
    )

    task_a.set_downstream(task_b)