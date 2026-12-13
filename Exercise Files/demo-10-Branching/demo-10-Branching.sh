##################### Demo-branching #####################

#1. Simple Branching Examples
#2. Environment Preparation
#3. Create Airflow Variable
#4. Full Data Pipeline Code

##################################################################
#1. Simple Branching Examples
##################################################################

# Demonstrate how conditional execution works using BranchPythonOperator
# A Task decides which branch of the DAG should execute based on condition 

# Show the .py  file under dags in VS code

# executing_branching_pipeline.py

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

# Goto the Airflow UI and refresh 

# Click on the "branchiing_pipeline" Dag from the Dag list

# Click on  "Graph" view so we can see the conditions

# Trigger the DAG in the Graph view and show that one of the branches is chosen (you may need to refresh for this)

# Switch to the "Grid" view and Trigger the dag once more 

# IMPORTANT: Re-run 2/3  times more (till both branches are hit at least once)

# Show that a different task is executed each time


# IMPORTANT: Delete the DAG so we start on a fresh slate


##################################################################
#2. Environment Preparation
##################################################################

# Make sure that datasets/insurance.csv is present in the airflow/datasets/ folder

# Delete all the files inside the "output" directory

 # Go back to "localhost:8080" ( Airflow UI )

##################################################################
#3. Create Airflow Variable
##################################################################

# IMPORTANT: Open up Admin -> Variables in a new tab

# Admin -> Variables -> "Add Variable"

Key: transform_action
Value: filter_by_southwest

Click on "Save"

# Close the tab 

##################################################################
#4.Full Data Pipeline Code
##################################################################
# Now update the code by copy pasting this new code

# executing_branching_02.py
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

# Go to the Airflow UI and Refresh the browser 

# Click on Graph View 

# Close the right side pane
# From  "Graph" page - zoom out so all the branches can be seen


# Run the code once and show that only 1 branch is executed and is in green

# Observe "southwest.csv" file is generated in output folder

# Open the file and show that all records are for the southwest


# Go back to "localhost:8080" (Airflow UI )

# Admin -> Variables (Open this in new tab)

#  Click on the Edit in front of our recently created variable "transform_action"


Key: transform_action
Value: groupby_region_smoker

Click on "Save"

# Close the Tab 

# Get back to the Airflow UI and Click on "Trigger"

# Observe the files in output/
# grouped_by_smoker.csv
# grouped_by_region.csv

# Open them and show in Numbers





















