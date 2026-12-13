############## Demo-Python_Pipeline_using_PythonOperator##########

# 1: Environment Setup
# 2: Basic Python Pipeline (Single Task)
# 3: Adding Data Cleaning
# 4: Full Pipeline with Parallel Execution

########################################################
# 1: Environment Setup
########################################################

# Stop Airflow 

# Create a folder "datasets" in root of airflow

airflow/datasets -> insurance.csv

# Show the insurance.csv file in Numbers so we can see the data (it has some null values spread out)

# Now open terminal and under airflow folder run below code to install pandas in the airflow virtual environment
$ pip install pandas

# datasets/ → Input data
# output/ → Processed results
# Pandas → Used for data processing

# Restart airflow

airflow standalone

##################################################
# 2: Basic Python Pipeline (Single Task)
##################################################

# Open the vs code and create a file named "executing_python_pipeline.py"

# And paste the below code 

# executing_python_pipeline.py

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

    read_csv_file_task


# Save the file


# Refresh the Airflow browser

# We can see our new dag "python_pipeline"

# Unpause the DAG - it will run through automatically

# On the "Grid" view check the logs and the XCom

# We can use the expand json button near value under xcom


########################################################
# 3: Adding Data Cleaning (XCom Usage)
########################################################

# Now let's add task to clean the data.
# Let's paste the new code to the executing_python_pipeline

# executing_python_pipeline_02.py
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

# Go to the Airflow UI -> Refresh the UI
# Show the Graph view and trigger this dag
# This will fail

# Show the logs of the remove_null_values task (this is the one that failed) - you will see

FileNotFoundError:

------------------

# Now make this fix - inside "remove_null_values"

# Replace this line

df = pd.read_json(json_data)

# with this line

df = pd.read_json(io.StringIO(json_data))


# Now trigger this DAG in the graph view

# Show the logs of both tasks - one will have null values, the other will not


# Observe the null values have been removed 


 ########################################################
# 4: Full Pipeline with Parallel Execution
 ########################################################

# Now we are going to write out the results to a folder
# Create a folder called "output" in airflow home directory

# airflow/output/

# Now update the code 
# executing_python_pipeline_03.py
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

# Go to Airflow Ui and refresh 
# Go to the "Graph" view and show the graph

# Now Trigger the Dag

# Open each file in the output/ one by one. We can observe we have successfully grouped by age, region and if smoker or not












