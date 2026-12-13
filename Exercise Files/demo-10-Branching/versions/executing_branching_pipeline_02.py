import os
import io
import pandas as pd
from datetime import datetime

from airflow.sdk import DAG
from airflow.sdk import Variable
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator

default_args = {
    'owner': 'loonycorn'
}

DAG_FOLDER = os.path.dirname(os.path.abspath(__file__))

DATASETS_PATH = os.path.join(DAG_FOLDER, '..', 'datasets', 'insurance.csv')

OUTPUT_PATH = os.path.join(DAG_FOLDER, '..', 'output', '{0}.csv')

def read_csv_file():
    df = pd.read_csv(DATASETS_PATH)
    
    return df.to_json()

def remove_null_values(ti):
    json_data = ti.xcom_pull(task_ids='read_csv_file')

    df = pd.read_json(io.StringIO(json_data))
    df = df.dropna()

    return df.to_json()

def determine_branch():
    transform_action = Variable.get("transform_action", default="groupby_region_smoker")
    
    if transform_action.startswith('filter'):
        return transform_action
    
    return 'groupby_region_smoker'

def filter_by_southwest(ti):
    json_data = ti.xcom_pull(task_ids='remove_null_values')
    df = pd.read_json(io.StringIO(json_data))

    region_df = df[df['region'] == 'southwest']
    output_path = OUTPUT_PATH.format('southwest')
    
    region_df.to_csv(output_path, index=False)

def filter_by_southeast(ti):
    json_data = ti.xcom_pull(task_ids='remove_null_values')
    df = pd.read_json(io.StringIO(json_data))

    region_df = df[df['region'] == 'southeast']
    output_path = OUTPUT_PATH.format('southeast')

    region_df.to_csv(output_path, index=False)

def filter_by_northwest(ti):
    json_data = ti.xcom_pull(task_ids='remove_null_values')
    df = pd.read_json(io.StringIO(json_data))

    region_df = df[df['region'] == 'northwest']
    output_path = OUTPUT_PATH.format('northwest')

    region_df.to_csv(output_path, index=False)

def filter_by_northeast(ti):
    json_data = ti.xcom_pull(task_ids='remove_null_values')
    df = pd.read_json(io.StringIO(json_data))

    region_df = df[df['region'] == 'northeast']
    output_path = OUTPUT_PATH.format('northeast')

    region_df.to_csv(output_path, index=False)

def groupby_region_smoker(ti):
    json_data = ti.xcom_pull(task_ids='remove_null_values')
    df = pd.read_json(io.StringIO(json_data))

    region_df = df.groupby('region').agg({
        'age': 'mean',
        'bmi': 'mean',
        'charges': 'mean'
    }).reset_index()

    region_path = OUTPUT_PATH.format('grouped_by_region')
    region_df.to_csv(region_path, index=False)
    
    smoker_df = df.groupby('smoker').agg({
        'age': 'mean',
        'bmi': 'mean',
        'charges': 'mean'
    }).reset_index()
    
    smoker_path = OUTPUT_PATH.format('grouped_by_smoker')
    smoker_df.to_csv(smoker_path, index=False)
    
with DAG(
    dag_id='branching_pipeline',
    description='Running a branching pipeline',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule='@once',
    catchup=False,
    tags=['python', 'transform', 'pipeline', 'branching']
) as dag:

    read_csv_file_task = PythonOperator(
        task_id='read_csv_file',
        python_callable=read_csv_file
    )

    remove_null_values_task = PythonOperator(
        task_id='remove_null_values',
        python_callable=remove_null_values
    )

    determine_branch_task = BranchPythonOperator(
        task_id='determine_branch',
        python_callable=determine_branch
    )

    filter_by_southwest_task = PythonOperator(
        task_id='filter_by_southwest',
        python_callable=filter_by_southwest
    )

    filter_by_southeast_task = PythonOperator(
        task_id='filter_by_southeast',
        python_callable=filter_by_southeast
    )

    filter_by_northwest_task = PythonOperator(
        task_id='filter_by_northwest',
        python_callable=filter_by_northwest
    )

    filter_by_northeast_task = PythonOperator(
        task_id='filter_by_northeast',
        python_callable=filter_by_northeast
    )

    groupby_region_smoker_task = PythonOperator(
        task_id='groupby_region_smoker',
        python_callable=groupby_region_smoker
    )

    read_csv_file_task >> remove_null_values_task >> determine_branch_task >> [
        filter_by_southwest_task,
        filter_by_southeast_task,
        filter_by_northwest_task,
        filter_by_northeast_task,
        groupby_region_smoker_task
    ]