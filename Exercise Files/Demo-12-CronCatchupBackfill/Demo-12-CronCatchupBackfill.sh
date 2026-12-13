############## Demo_11-cron_catchup_backfill ###########

# 1. Cron, Catchup & Backfill
# 2. Changing Cron Expression
# 3. Catchup = False 
# 4. Backfill (CLI)
# 5. Backfill using UI 

######################################################################################################
# 1. Cron, Catchup & Backfill
######################################################################################################

# executing_cron_catchup_backfill.py

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from datetime import datetime
from random import choice

default_args = {
    'owner': 'loonycorn'
}

def choose_branch():
    return choice([True, False])

def branch(ti):
    if ti.xcom_pull(task_ids='taskChoose'):
        return 'taskC'
    else:
        return 'taskE'

def task_c():
    print("TASK C executed!")

with DAG(
    dag_id='cron_catchup_backfill',
    description='Using Crons, Catchup and Backfill',
    default_args=default_args,
    start_date=datetime(2026, 5, 1),
    schedule='0 0 * * *',
    catchup=True,
    tags=['demo', 'cron', 'catchup']
) as dag:

    taskA = BashOperator(
        task_id='taskA',
        bash_command='echo TASK A has executed!'
    )
    taskChoose = PythonOperator(
        task_id='taskChoose',
        python_callable=choose_branch
    )
    taskBranch = BranchPythonOperator(
        task_id='taskBranch',
        python_callable=branch
    )
    taskC = PythonOperator(
        task_id='taskC',
        python_callable=task_c
    )
    taskD = BashOperator(
        task_id='taskD',
        bash_command='echo TASK D has executed!'
    )
    taskE = EmptyOperator(
        task_id='taskE',
    )

    taskA >> taskChoose >> taskBranch
    taskBranch >> [taskC, taskE]
    taskC >> taskD


# Above we have created a simple DAG lets run this, also observe we have set "start_date=datetime(2026, 5, 1), 

# Goto browser and refresh

# Click on the "cron_catchup_backfill"

# Show the "Graph" view so we can see the conditions

# Assuming we are in the "Grid View" we can see there is many tasks ready for execution

#  unpause the dag

# Once the execution is complete

# We can observe that from the past 10-12 days DAGs have been run

# Next click on the "Calander View" we can see all the days when the DAG was run

# this is happening because we have set catchup to True


######################################################################################################
# 2. Changing Cron Expression
######################################################################################################

# IMPORTANT: Delete the DAG from the Airflow UI (so we can start from scratch)

# This cron expression means "run the task every 12 hours on Saturdays at midnight". The "0" in the first field means "at the start of the hour", the "*/12" in the second field means "every 12 hours", the "6" in the fifth field means "on Saturdays", and the "0" in the sixth field means "at midnight". The third and fourth fields, " * *", represent "every day and every month", respectively.

# So, if you set a DAG to use this cron expression as the schedule_interval, the DAG will run the task every 12 hours on Saturdays at midnight. For example, the task will run at midnight and at noon on Saturdays.

# Just change the cron expression

    start_date=datetime(2026, 4, 1),
    schedule = '0 */12 * * 6,0',


# Above we have created a simple DAG lets run this, also observe we have set start_date=datetime(2026, 4, 5),

# By default catchup will be True (also explicitly set to true)

# Goto browser and refresh

# Click on the "cron_catchup_backfill"

# Assuming we are in the "Grid View" we can see there is tasks ready for execution

# unpause the dag

# Watch as the DAG catches up

# Show the Calendar - this runs only on the weekends

# IMPORTANT: Make sure you go backwards to April 2026 and show that it has run on the weekends of April 2026


######################################################################################################
# 3. Catchup = False 
######################################################################################################

# Delete the DAG from earlier (for a fresh start)

# Make only one change

catchup = False


# Goto browser and refresh
# Click on the "cron_catchup_backfill"

# Assuming we are in the "Grid View" we can see there is 3 tasks ready for execution

# unpause the DAG

# We can observe here only one run has been complete ie of today

# Click on the Calendar view and show this

# Hover over the one day where the run was executed (should be the previous Saturday or Sunday)

######################################################################################################
# 4. Backfill (CLI)
######################################################################################################

# Open a new terminal
$ source airflow-venv/bin/activate

$ cal
# This will display the calander in terminal

$ airflow backfill create \
  --dag-id cron_catchup_backfill \
  --from-date 2026-01-01 \
  --to-date 2026-01-31


# Goto browser and refresh

# Assuming we are in the "Grid View"

#, hit refresh if you cannot see anything

# Observe now we have  extra runs with a reverse arrow on them if we hover on the runs

# we can observe the type is backfill

# Now click on "Calander View" and see the details

# Scroll back to Jan 2026 and show that this has been backfilled

######################################################################################################
# 5. Backfill using UI 
######################################################################################################

# Delete the DAG and refresh the browser again 

# From the Dag list page 
# Click on DAG -> Click on Trigger -> Click on "Backfill"

# Under the data range  
# From : 1-Mar-2026
# To : 31-Mar-2026

# Tick on "All runs"
# Tick on "Unpause cron_catch_backfill" on trigger 

# Click on "Run Backfill"
# unpause the Dag 

# Now click on "Calander View" and see the details

# Scroll back to March 2026 and show that this has been backfilled


