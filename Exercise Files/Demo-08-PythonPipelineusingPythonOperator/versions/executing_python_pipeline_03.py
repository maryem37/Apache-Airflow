import os
import io
import pandas as pd
from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner': 'loonycorn'
}

DAG_FOLDER = os.path.dirname(os.path.abspath(__file__))

OUTPUT_DIR = os.path.join(DAG_FOLDER, '..', 'output')


def read_csv_file():

    file_path = os.path.join(
        DAG_FOLDER,
        '..',
        'datasets',
        'insurance.csv'
    )

    file_path = os.path.abspath(file_path)

    df = pd.read_csv(file_path)

    print(df)

    return df.to_json()

def remove_null_values(ti):
    json_data = ti.xcom_pull(task_ids='read_csv_file')

    df = pd.read_json(io.StringIO(json_data))

    df = df.dropna()

    print(df)
    
    return df.to_json()

def groupby_smoker(ti):
    json_data = ti.xcom_pull(task_ids='remove_null_values')
    df = pd.read_json(io.StringIO(json_data))

    smoker_df = df.groupby('smoker').agg({
        'age': 'mean',
        'bmi': 'mean',
        'charges': 'mean'
    }).reset_index()
    
    output_path = os.path.join(OUTPUT_DIR, 'grouped_by_smoker.csv')
    
    smoker_df.to_csv(output_path, index=False)

def groupby_region(ti):
    json_data = ti.xcom_pull(task_ids='remove_null_values')
    df = pd.read_json(io.StringIO(json_data))
    
    region_df = df.groupby('region').agg({
        'age': 'mean',
        'bmi': 'mean',
        'charges': 'mean'
    }).reset_index()

    output_path = os.path.join(OUTPUT_DIR, 'grouped_by_region.csv')

    region_df.to_csv(output_path, index=False)

with DAG(
    dag_id='python_pipeline',
    description='Running a Python pipeline',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule='@once',
    catchup=False,
    tags=['python', 'transform', 'pipeline']
) as dag:
    read_csv_file_task = PythonOperator(
        task_id='read_csv_file',
        python_callable=read_csv_file
    )

    remove_null_values_task = PythonOperator(
        task_id='remove_null_values',
        python_callable=remove_null_values
    )

    groupby_smoker_task = PythonOperator(
        task_id='groupby_smoker',
        python_callable=groupby_smoker
    )

    groupby_region_task = PythonOperator(
        task_id='groupby_region',
        python_callable=groupby_region
    )

    read_csv_file_task >> remove_null_values_task >> \
        [groupby_smoker_task, groupby_region_task]