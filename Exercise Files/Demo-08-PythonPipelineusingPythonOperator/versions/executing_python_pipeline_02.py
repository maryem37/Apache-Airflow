import os, io

import pandas as pd
from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner': 'loonycorn'
}

ROOT_FOLDER = os.path.dirname(os.path.abspath(__file__))

def read_csv_file():

    file_path = os.path.join(
        ROOT_FOLDER,
        '..',
        'datasets',
        'insurance.csv'
    )

    df = pd.read_csv(file_path)

    print(df)

    return df.to_json()


def remove_null_values(ti):
    json_data = ti.xcom_pull(task_ids='read_csv_file')
    
    df = pd.read_json(json_data)
    
    df = df.dropna()

    print(df)

    return df.to_json()


with DAG(
    dag_id = 'python_pipeline',
    description = 'Running a Python pipeline',
    default_args = default_args,
    start_date=datetime(2026, 1, 1),
    schedule='@once',
    catchup=False,
    tags = ['python', 'transform', 'pipeline']
) as dag:

    read_csv_file_task = PythonOperator(
        task_id='read_csv_file',
        python_callable=read_csv_file
    )

    remove_null_values_task = PythonOperator(
        task_id='remove_null_values',
        python_callable=remove_null_values
    )
    
    read_csv_file_task >> remove_null_values_task