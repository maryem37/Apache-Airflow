from datetime import datetime
from random import choice

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator


default_args = {
    'owner': 'loonycorn',
}

def has_driving_license_fn():
    return choice([True, False])


def branch_fn(ti):
    if ti.xcom_pull(task_ids='has_driving_license'):
        return 'eligible_to_drive'
    else:
        return 'not_eligible_to_drive'


def eligible_to_drive_fn():
    print("You can drive, you have a license!")


def not_eligible_to_drive_fn():
    print("I'm afraid you are out of luck, you need a license to drive")


with DAG(
    dag_id='branching_pipeline',
    description='Running branching pipelines',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule='@once',
    catchup=False,
    tags=['branching', 'conditions'],
) as dag:
    
    has_license_task = PythonOperator(
        task_id='has_driving_license',
        python_callable=has_driving_license_fn,
    )

    branch_task = BranchPythonOperator(
        task_id='branch',
        python_callable=branch_fn,
    )

    eligible_task = PythonOperator(
        task_id='eligible_to_drive',
        python_callable=eligible_to_drive_fn,
    )

    not_eligible_task = PythonOperator(
        task_id='not_eligible_to_drive',
        python_callable=not_eligible_to_drive_fn,
    )

    has_license_task >> branch_task >> [eligible_task, not_eligible_task]