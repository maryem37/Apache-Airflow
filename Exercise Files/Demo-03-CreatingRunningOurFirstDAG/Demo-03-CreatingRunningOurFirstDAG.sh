##################### demo03-Creating_Running_Our_First_DAG ###################  
# 1 — Resetting Airflow
# 2- DAG Folder & Discovery
# 3 — First DAG
# 4 — UI Behavior
# 5 — Updating Schedule & Tags
# 6 — Using with DAG
# 7 — Logs Explanation


###############################################################
# 1 — Resetting Airflow
###############################################################
# Stop the airflow ctrl+c 

# Open up the airflow.cfg file and show load_examples=True

# Don't change anything, we will change this using environment variables

# Disable Example DAGs

export AIRFLOW__CORE__LOAD_EXAMPLES=False

airflow db reset

airflow standalone


Now go back to the browser hit refresh

We can see now under Dags we dont have any sample example 


###############################################################
# 2- DAG Folder & Discovery
###############################################################


# Now open the "airflow" folder is "vscode" present in "~/airflow"

Click on "New Folder" and Name it as dags (This should be under airflow folder)

# Once the "dags" folder is created we will be creating al of our DAGs inside this folder

Now click on "New File" -> to create a our very first python file "simple_hello_world.py" inside "dags" folder 

###############################################################
# 3 — First DAG
###############################################################


# simple_hello_world.py


from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
    'owner' : 'loonycorn',
}

dag = DAG(
    dag_id='hello_world',
    description = 'Our first "Hello World" DAG!',
    default_args = default_args,
    schedule = None,
    catchup = False
)

task = BashOperator(
    task_id = 'hello_world_task',
    bash_command = 'echo Hello World!',
    dag = dag
)


###############################################################
# 4 — UI Behavior
###############################################################


# Refresh the UI

# Now observe we have a new DAG called "hello_world" 

# scheduled "None" and the next run set to no time

# Click on the "hello_world" DAG

# we can see "loonycorn" as its owner 

# Also we can see we have only one task 

# Now goto the "Graph View" here we see one operator called "hello_world_task" which  is a BashOperator

# Click on "Grid view" to get back 

#  Next we can click on "Details" to see all the details for the DAG

# Click on "Code" to show that the code that you wrote is here

-----------

# unpause the dags 

# Click on the Play -> (Trigger DAG button on the top-right to run this task)

# (Make sure "Single Run" is select -> Click on "Trigger")

# It should run through successfully

# Now we can see all the DAG details of the run in the "Grid View" 

# Click on the task "hello_world_task" at the left side (Click on the square box)

# Show the "Hello World!" in the logs

# Click on the recent run date and timings
	# Click on "Logs" , "Rendered Templates" , "Xcom", "Details"

# Now lets switch to "Graph View" 

# Can see the "hello_world_task" outlined in green with "Success" written within it


###############################################################
# 5 — Updating Schedule & Tags
###############################################################


# Change the schedule interval and add tags for the DAG
# Replace the "schedule=None" with below

    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    tags = ['beginner', 'bash', 'hello world'],


# Change what the bash operator prints out to screen

    bash_command = 'echo Hello World once again!',



# Go to the main Airflow UI which lists the DAGs

# Refresh the browser

# Show that tags have been added to this DAG

# Show that the Next Run timings got updated

# Click on 

Dag Runs

Task Instances

# Show that the the DAG has run through twice (once our manual trigger, once after we scheduled the DAG)

------------------------------

# Come back to Dags


# Click on "Logs" here we can see the new message " Hello world once again!"


# Select the latest run with the new message and parameters using the graphs on the left pane

# Click on the small green square of the task

# Click on the "Logs" tab

# Show the updated message Hello world once again!


###############################################################
# 6 — Using the context manager (with keyword)
###############################################################



# There is another way of running the same above DAG as shown below

# Change the code to be as shown below

# simple_hello_world.py (simple_hello_world_03.py)

from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
    'owner' : 'loonycorn'
}

with DAG(
    dag_id='hello_world',
    description = 'Our first "Hello World" DAG!',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    tags = ['beginner', 'bash', 'hello world'],
    catchup = False
) as dag:

    task = BashOperator(
        task_id = 'hello_world_task',
        bash_command = 'echo Hello - created a DAG using with!'
    )


# On the Airflow UI, Click on the Airflow icon to refresh the UI

# Go to Code and show the new code has been picked up

# On the Grid view run the DAG once again

# Select the task and show the logs

# See that Hello - created a DAG using with! is printed out


###############################################################
# 7 — Errors in DAGs
###############################################################

# Go back to the simple_hello_world.py and change

    catchup=No

# Go to the DAGs page in Airflow

No Dags found

# Click on the red error icon next to 0 dags

# Double click on the error in the dialog - you should see

Traceback (most recent call last):
  File "<frozen importlib._bootstrap>", line 488, in _call_with_frames_removed
  File "/Users/jananiravi/airflow/dags/simple_hello_world.py", line 15, in <module>
    catchup=No
            ^^
NameError: name 'No' is not defined

# Now go back to simple_hello_world.py and change back to 

    catchup=False

# Back to the DAGs UI and now we should see the DAG listed

###############################################################
# 7 — Dag folder and Logs Explanation
###############################################################

# Go to the terminal to the airflow/ folder


$ airflow config get-value core dags_folder

# Now show logs

$ cd logs

$ ls -l 

$ ls -l dag_id=hello_world 

# Show that the logs for the tasks are present here

# There should be one file for each run of the DAG


