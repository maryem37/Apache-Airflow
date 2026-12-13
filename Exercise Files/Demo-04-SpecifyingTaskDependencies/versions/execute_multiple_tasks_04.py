import os
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


DAGS_DIR = os.path.dirname(os.path.abspath(__file__))

default_args = {
   'owner' : 'loonycorn'
}

with DAG(
    dag_id = 'executing_multiple_tasks',
    description = 'DAG with multiple tasks and dependencies',
    default_args = default_args,
    start_date=datetime(2026, 1, 1),
    schedule = timedelta(days=1),
    catchup=False,
    tags = ['scripts', 'template search'],
    template_searchpath=[os.path.join(DAGS_DIR, "bash_scripts")],
) as dag:

    task_a = BashOperator(
        task_id = 'task_a',
        bash_command = 'task_a.sh'
    )

    task_b = BashOperator(
        task_id = 'task_b',
        bash_command = 'task_b.sh',
        skip_on_exit_code=99
    )

    task_c = BashOperator(
        task_id = 'task_c',
        bash_command = 'task_c.sh'
    )
    
    task_d = BashOperator(
        task_id = 'task_d',
        bash_command = 'task_d.sh'
    )

    task_e = BashOperator(
        task_id = 'task_e',
        bash_command = 'task_e.sh'
    )

    task_f = BashOperator(
        task_id = 'task_f',
        bash_command = 'task_f.sh'
    )

    task_g = BashOperator(
        task_id = 'task_g',
        bash_command = 'task_g.sh'
    )

    task_a >> task_b >> task_e

    task_a >> task_c >> task_f

    task_a >> task_d >> task_g