
#############Demo-TaskContext ##############


##################################################################
# 1 — Airflow Task Context
###################################################################



# In task_context.py under dags/

# task_context_01.py 

from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner': 'loonycorn'
}

def explore_context(**context):
    print("CONTEXT KEYS:")
    for key in context.keys():
        print(f"  {key}")
    print("END")

with DAG(
    dag_id='understanding_context',
    description='Exploring the Airflow context object',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    tags=['context', 'python']
) as dag:
    explore_task = PythonOperator(
        task_id='explore_context',
        python_callable=explore_context
    )


# In the GridView trigger the task

# Select the task in the DAG

# Click on the Logs - show what values are present in the context

##################################################################
# 2 — Accessing data from the context
###################################################################

# Replace the explore_context function with this

# task_context_02.py 


def explore_context(**context):
    logical_date = context['logical_date']
    data_interval_start = context['data_interval_start']
    data_interval_end = context['data_interval_end']
    dag_id = context['dag'].dag_id
    task_id = context['task'].task_id
    run_id = context['run_id']

    print(f"DAG ID:               {dag_id}")
    print(f"Task ID:              {task_id}")
    print(f"Run ID:               {run_id}")
    print(f"Logical date:         {logical_date}")
    print(f"Data interval start:  {data_interval_start}")
    print(f"Data interval end:    {data_interval_end}")

# In the GridView trigger the task

# Select the task in the DAG

# Click on the Logs - show what values are present in the context


##################################################################
# 3 — Accessing data cleanly
###################################################################

# Replace the explore_context function with this

# task_context_03.py 

def explore_context(
    logical_date, data_interval_start, 
    data_interval_end, run_id, dag, task
):
    print(f"DAG ID:               {dag.dag_id}")
    print(f"Task ID:              {task.task_id}")
    print(f"Run ID:               {run_id}")
    print(f"Logical date:         {logical_date}")
    print(f"Data interval start:  {data_interval_start}")
    print(f"Data interval end:    {data_interval_end}")

# In the GridView trigger the task

# Select the task in the DAG

# Click on the Logs - show what values are present in the context


##################################################################
# 4 — Accessing the context and opt_kwargs
###################################################################

# Update the code

# task_context_04.py 

from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner': 'loonycorn'
}

def process_sales_report(
    region, quarter, 
    logical_date, data_interval_start, 
    data_interval_end, run_id
):
    print(f"---- Sales Report Processing ----")
    print(f"Processing Q{quarter} sales report for {region} region")
    print(f"Run ID:               {run_id}")
    print(f"Logical date:         {logical_date}")
    print(f"Data interval start:  {data_interval_start}")
    print(f"Data interval end:    {data_interval_end}")


with DAG(
    dag_id='understanding_context',
    description='Exploring the Airflow context object',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    tags=['context', 'python']
) as dag:
    north_america_report = PythonOperator(
        task_id='process_north_america_report',
        python_callable=process_sales_report,
        op_kwargs={
            'region': 'North America',
            'quarter': 1
        }
    )

    europe_report = PythonOperator(
        task_id='process_europe_report',
        python_callable=process_sales_report,
        op_kwargs={
            'region': 'Europe',
            'quarter': 2
        }
    )

    asia_report = PythonOperator(
        task_id='process_asia_report',
        python_callable=process_sales_report,
        op_kwargs={
            'region': 'Asia',
            'quarter': 3
        }
    )

    [north_america_report, europe_report, asia_report]


# Go to the UI

# Trigger the DAG

# Expand the pane on the right so you can minimize scrolling horizontally

# Click on each of the tasks and show the logs







