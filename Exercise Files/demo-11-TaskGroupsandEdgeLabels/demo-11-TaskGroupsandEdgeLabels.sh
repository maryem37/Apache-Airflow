############### Demo-Task_Groups_and_Edge_Labels ##########################

#1. Task Groups and Edge Labels

###########################################################################
#1. Task Groups and Edge Labels
###########################################################################

# From the Airflow UI 

# Click on "Admin" ->  Go to the "variables"  
# Click on "Edit"

# ( Admin -> Variables -> Edit)

# Update this variable

Key: transform_action
Value: filter_by_northwest

# Click on "Save"

import os
import io
import pandas as pd
from datetime import datetime

from airflow.sdk import DAG, TaskGroup, Variable
from airflow.utils.edgemodifier import Label
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator

default_args = {
    "owner": "loonycorn"
}

DAG_FOLDER = os.path.dirname(os.path.abspath(__file__))
DATASETS_PATH = os.path.join(DAG_FOLDER, "..", "datasets", "insurance.csv")
OUTPUT_PATH = os.path.join(DAG_FOLDER, "..", "output", "{0}.csv")


def read_csv_file(ti):
    df = pd.read_csv(DATASETS_PATH)

    ti.xcom_push(key="my_csv", value=df.to_json())


def remove_null_values(ti):
    json_data = ti.xcom_pull(
        task_ids="reading_and_preprocessing.read_csv_file",
        key="my_csv"
    )

    df = pd.read_json(io.StringIO(json_data))
    df = df.dropna()
    
    ti.xcom_push(key="my_clean_csv", value=df.to_json())


def determine_branch():
    transform_action = Variable.get("transform_action", 
        default="groupby_region_smoker")

    if transform_action and transform_action.startswith("filter"):
        return f"filtering.{transform_action}"
    if transform_action == "groupby_region_smoker":
        return "grouping.groupby_region_smoker"

    raise ValueError(f"Invalid transform_action: {transform_action}")


def filter_by_southwest(ti):
    json_data = ti.xcom_pull(
        task_ids="reading_and_preprocessing.remove_null_values",
        key="my_clean_csv"
    )

    df = pd.read_json(io.StringIO(json_data))
    region_df = df[df["region"] == "southwest"]
    
    output_path = OUTPUT_PATH.format("southwest")
    
    region_df.to_csv(output_path, index=False)
    

def filter_by_southeast(ti):
    json_data = ti.xcom_pull(
        task_ids="reading_and_preprocessing.remove_null_values",
        key="my_clean_csv"
    )

    df = pd.read_json(io.StringIO(json_data))
    region_df = df[df["region"] == "southeast"]
    
    output_path = OUTPUT_PATH.format("southeast")
    region_df.to_csv(output_path, index=False)
    

def filter_by_northwest(ti):
    json_data = ti.xcom_pull(
        task_ids="reading_and_preprocessing.remove_null_values",
        key="my_clean_csv"
    )

    df = pd.read_json(io.StringIO(json_data))
    region_df = df[df["region"] == "northwest"]

    output_path = OUTPUT_PATH.format("northwest")
    region_df.to_csv(output_path, index=False)


def filter_by_northeast(ti):
    json_data = ti.xcom_pull(
        task_ids="reading_and_preprocessing.remove_null_values",
        key="my_clean_csv"
    )

    df = pd.read_json(io.StringIO(json_data))
    region_df = df[df["region"] == "northeast"]

    output_path = OUTPUT_PATH.format("northeast")
    region_df.to_csv(output_path, index=False)


def groupby_region_smoker(ti):
    json_data = ti.xcom_pull(
        task_ids="reading_and_preprocessing.remove_null_values",
        key="my_clean_csv"
    )

    df = pd.read_json(io.StringIO(json_data))

    region_df = df.groupby("region").agg({
        "age": "mean",
        "bmi": "mean",
        "charges": "mean"
    }).reset_index()

    region_path = OUTPUT_PATH.format("grouped_by_region")
    region_df.to_csv(region_path, index=False)

    smoker_df = df.groupby("smoker").agg({
        "age": "mean",
        "bmi": "mean",
        "charges": "mean"
    }).reset_index()

    smoker_path = OUTPUT_PATH.format("grouped_by_smoker")
    smoker_df.to_csv(smoker_path, index=False)


with DAG(
    dag_id="taskgroups_and_edgelabels",
    description="Branching pipeline with TaskGroups and EdgeLabels",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@once",
    catchup=False,
    tags=["python", "taskgroups", "edgelabels", "branching"]
) as dag:

    with TaskGroup(group_id="reading_and_preprocessing") 
    as reading_and_preprocessing:
        read_task = PythonOperator(
            task_id="read_csv_file",
            python_callable=read_csv_file
        )
        clean_task = PythonOperator(
            task_id="remove_null_values",
            python_callable=remove_null_values
        )
        read_task >> clean_task

    branch_task = BranchPythonOperator(
        task_id="determine_branch",
        python_callable=determine_branch
    )

    with TaskGroup(group_id="filtering") as filtering:
        southwest_task = PythonOperator(
            task_id="filter_by_southwest",
            python_callable=filter_by_southwest
        )
        southeast_task = PythonOperator(
            task_id="filter_by_southeast",
            python_callable=filter_by_southeast
        )
        northwest_task = PythonOperator(
            task_id="filter_by_northwest",
            python_callable=filter_by_northwest
        )
        northeast_task = PythonOperator(
            task_id="filter_by_northeast",
            python_callable=filter_by_northeast
        )

    with TaskGroup(group_id="grouping") as grouping:
        group_task = PythonOperator(
            task_id="groupby_region_smoker",
            python_callable=groupby_region_smoker
        )

    reading_and_preprocessing >> Label("preprocessed data") \
        >> branch_task >> Label("branch on condition") >> \
            [filtering, grouping]


# Open up the Airflow UI

# Go to the "Graph" view and show how the graph looks

# For each TaskGroup double-click and show the details (zoom out as needed)
# Double-click and close each TaskGroup when done

# Click on "Trigger"

# Go to the "Grid" view and show what the results look like

# Show the output folder and the northwest.csv file


