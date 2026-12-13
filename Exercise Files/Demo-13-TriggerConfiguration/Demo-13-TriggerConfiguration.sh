############## Demo-12-TriggerConfiguration ###########

##################################################
# 1. Logical Dates
##################################################
# IMPORTANT: Make sure you delete the previous DAG

# Continue with the same pipeline executing_cron_catchup_backfill.py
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

def choose_branch(logical_date):
    print(f"Logical date received by task: {logical_date}")
    logical_date_ist = logical_date.in_timezone("Asia/Kolkata")

    print(f"Logical date in UTC: {logical_date}")
    print(f"Logical date in IST: {logical_date_ist}")
    print(f"Day of week in IST: {logical_date_ist.strftime('%A')}")

    if logical_date_ist.weekday() == 5:  # Saturday
        print("Saturday run → taking taskC path")
        return 'taskC'
    else:                                # Sunday
        print("Sunday run → taking taskE path")
        return 'taskE'

def task_c(logical_date):
    print("TASK C executed!")


with DAG(
    dag_id='cron_catchup_backfill',
    description='Using Crons, Catchup and Backfill',
    default_args=default_args,
    start_date=datetime(2026, 4, 5),
    schedule = '0 */12 * * 6,0',
    catchup=False,
    tags=["demo", "cron", "catchup", "logical-date"],
) as dag:

    taskA = BashOperator(
        task_id='taskA',
        bash_command='echo TASK A has executed!'
    )
    taskBranch = BranchPythonOperator(
        task_id="taskBranch",
        python_callable=choose_branch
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

    taskA >> taskBranch
    taskBranch >> [taskC, taskE]
    taskC >> taskD


# This is the same DAG executing every 12 hours on Saturday and Sunday
# The branching operator is different. A different branch will run based on whether the run is scheduled for Saturday or Sunday (based on logical date)
# I've based it on IST, but you should base it on where you are located in the world

# Goto browser and refresh

# Click on the "cron_catchup_backfill"

# Show the "Graph" view so we can see the conditions

# Go to the "Grid View"

# Now unpause the DAG and let it run through once

# Click on "taskBranch" of this run and show Logs
# Please note the date will be whatever date you are recording this

[2026-05-10 08:23:23] INFO - Logical date in UTC: 2026-05-10 00:00:00+00:00
[2026-05-10 08:23:23] INFO - Logical date in IST: 2026-05-10 05:30:00+05:30
[2026-05-10 08:23:23] INFO - Day of week in IST: Sunday
[2026-05-10 08:23:23] INFO - Sunday run → taking taskE path
[2026-05-10 08:23:23] INFO - Done. Returned value was: taskE

----------------

# Now click on Trigger

# Change the Logical Date

11/04/2026 (11-Apr-2026) # This is a Saturday

# taskC and taskD should be executed

# Click on "taskBranch" of this run and show Logs
[2026-05-10 09:28:38] INFO - Logical date received by task: 2026-04-11 03:57:40+00:00
[2026-05-10 09:28:38] INFO - Logical date in UTC: 2026-04-11 03:57:40+00:00
[2026-05-10 09:28:38] INFO - Logical date in IST: 2026-04-11 09:27:40+05:30
[2026-05-10 09:28:38] INFO - Day of week in IST: Saturday
[2026-05-10 09:28:38] INFO - Saturday run → taking taskC path
[2026-05-10 09:28:38] INFO - Done. Returned value was: taskC


----------------

# Now click on Trigger again

# Change the Logical Date

12/04/2026 (12-Apr-2026) # This is a Sunday

# TaskE should be executed

# Click on "taskBranch" of this run and show Logs
[2026-05-10 09:31:26] INFO - Logical date received by task: 2026-04-12 04:01:14+00:00
[2026-05-10 09:31:26] INFO - Logical date in UTC: 2026-04-12 04:01:14+00:00
[2026-05-10 09:31:26] INFO - Logical date in IST: 2026-04-12 09:31:14+05:30
[2026-05-10 09:31:26] INFO - Day of week in IST: Sunday
[2026-05-10 09:31:26] INFO - Sunday run → taking taskE path
[2026-05-10 09:31:26] INFO - Done. Returned value was: taskE



##################################################
# 2. Data Interval
##################################################

# executing_cron_catchup_backfill_02.py

# IMPORTANT: Delete the DAG - start on a fresh slate

# Now replace the code in choose_branch in the demo (other code remains the same)


def choose_branch(data_interval_start, data_interval_end):
    print(f"Data interval start (UTC): {data_interval_start}")
    print(f"Data interval end (UTC):   {data_interval_end}")

    start_ist = data_interval_start.in_timezone("Asia/Kolkata")
    end_ist = data_interval_end.in_timezone("Asia/Kolkata")

    print(f"Data interval start (IST): {start_ist}")
    print(f"Data interval end (IST):   {end_ist}")

    print(f"Fetching records from {start_ist.strftime('%d %b %Y %H:%M')} "
          f"to {end_ist.strftime('%d %b %Y %H:%M')} IST")

    print(f"Processing {(data_interval_end - data_interval_start).days} day(s) of data")

    if choice([True, False]):
        print("Randomly selected -> routing to taskC")
        return 'taskC'
    else:
        print("Randomly selected -> routing to taskE")
        return 'taskE'

# In the UI unpause the DAG and let it run through for the current run

# Click on taskBranch and show the Logs

----------

# Now click on Trigger

# Click on "Specify Manually" - this will give us the Data Interval

Start: 1-April-2026
End: 30-Apr-2026

# Click on the taskBranch of this run and show logs

[2026-05-10 10:05:17] INFO - Data interval start (UTC): 2026-04-01 04:35:00+00:00
[2026-05-10 10:05:17] INFO - Data interval end (UTC):   2026-04-30 04:35:00+00:00
[2026-05-10 10:05:17] INFO - Data interval start (IST): 2026-04-01 10:05:00+05:30
[2026-05-10 10:05:17] INFO - Data interval end (IST):   2026-04-30 10:05:00+05:30
[2026-05-10 10:05:17] INFO - Fetching records from 01 Apr 2026 10:05 to 30 Apr 2026 10:05 IST
[2026-05-10 10:05:17] INFO - Processing 29 day(s) of data


##################################################
# 3. DAG Configuration
##################################################

# executing_cron_catchup_backfill_03.py

# IMPORTANT: Delete the DAG - start on a fresh slate

# Now replace the code in choose_branch in the demo (other code remains the same)


def choose_branch(dag_run):
    config = dag_run.conf
    print(f"Configuration received: {config}")

    region = config.get('region', None)
    print(f"Region: {region}")

    if region == 'north':
        print("North region detected -> routing to taskC")
        return 'taskC'
    elif region == 'south':
        print("South region detected-> routing to taskE")
        return 'taskE'
    else:
        print(f"Unknown or missing region '{region}' → routing to taskE by default")
        return 'taskE'

# On the UI unpause the DAG and let it run through

# Click on taskBranch and show the logs

[2026-05-10 10:22:53] INFO - Configuration received: {}
[2026-05-10 10:22:53] INFO - Region: None
[2026-05-10 10:22:53] INFO - Unknown or missing region 'None' → routing to taskE by default


----------------------

# Now trigger the DAG

# In the Advanced Options -> Configuration

{"region": "north"}


# Click on taskBranch and show the logs

[2026-05-10 10:27:48] INFO - Configuration received: {'region': 'north'}
[2026-05-10 10:27:48] INFO - Region: north
[2026-05-10 10:27:48] INFO - North region detected -> routing to taskC



----------------------

# Now trigger the DAG

# In the Advanced Options -> Configuration

{"region": "north"}


# Click on taskBranch and show the logs

[2026-05-10 10:27:48] INFO - Configuration received: {'region': 'north'}
[2026-05-10 10:27:48] INFO - Region: north
[2026-05-10 10:27:48] INFO - North region detected -> routing to taskC



----------------------

# Now trigger the DAG

# Set the DAG run id

run_south_id


# In the Advanced Options -> Configuration

{"region": "south"}


# Click on taskBranch and show the logs

[2026-05-10 10:29:25] INFO - Configuration received: {'region': 'south'}
[2026-05-10 10:29:25] INFO - Region: south
[2026-05-10 10:29:25] INFO - South region detected-> routing to taskE

# Click on cron_catchup_backfill on the top right

# Click on the "Runs" tab

# Show that the latest run is called run_south_id






