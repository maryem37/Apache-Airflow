##################### demo04-Specifying_Task_Dependencies ###################  

# 1 — First Version (taskA → taskB)
# 2 — set_upstream vs set_downstream
# 3 — Multiple Dependencies (Parallel Execution)
# 4 — Bitshift Operators
# 5 - BashOperator

###############################################################
# 1 — First Version (taskA → taskB)
###############################################################


# Create a new file called "execute_multiple_tasks.py" inside "dags" folder in vscode

# execute_multiple_tasks_01.py

from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
   'owner' : 'loonycorn'
}

with DAG(
    dag_id = 'executing_multiple_tasks',
    description = 'DAG with multiple tasks and dependencies',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@once',
    catchup = False
) as dag:

    task_a = BashOperator(
        task_id = 'task_a',
        bash_command = 'echo TASK A has executed!'
    )

    task_b = BashOperator(
        task_id = 'task_b',
        bash_command = 'echo TASK B has executed!'
    )

    task_a.set_downstream(task_b)


# Goto browser and refresh (even ater refrshing the browser it took little time for me reflect)

# Click on the "executing_multiple_tasks"

# Goto "Graph View" observe here we have taskA  followed by taskB which is the downstream been set 

# Unpause the Dag by Toggle the ON switch 

# Explicitly run the task if it does not run

# Now click on the "taskA" 
# Now scroll down a bit we can observe we have succesfully printed TASK A is executed!

# Go back and click on the "taskB" 
# Now scroll down a bit we can observe we have succesfully printed TASK B is executed!

######################################################
# 2 — set_upstream vs set_downstream
#################################################

# Now make one small change to the code

taskA.set_upstream(taskB)


# Back to the airflow UI and click on "Graph" 

# Show that task B now has to run before task A

# In the "Grid" view explicitly trigger a run

# Notice that the task order on the left side has been swapped



#######################################################################
# 3 — Multiple Dependencies (Parallel Execution)
######################################################################


# executing_multiple_tasks.py

from datetime import datetime,timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
   'owner' : 'loonycorn'
}

with DAG(
    dag_id = 'executing_multiple_tasks',
    description = 'DAG with multiple tasks and dependencies',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = timedelta(days=1),
    catchup=False,
    tags = ['upstream', 'downstream']
) as dag:

    task_a = BashOperator(
        task_id = 'task_a',
        bash_command = '''
            echo TASK A has started!
            
            for i in {1..10}
            do
                echo TASK A printing $i
            done

            echo TASK A has ended!
        '''
    )

    task_b = BashOperator(
        task_id = 'task_b',
        bash_command = '''
            echo TASK B has started!
            sleep 4
            echo TASK B has ended!
        '''
    )

    task_c = BashOperator(
        task_id = 'task_c',
        bash_command = '''
            echo TASK C has started!
            sleep 15
            echo TASK C has ended!
        '''
    )
    
    task_d = BashOperator(
        task_id = 'task_d',
        bash_command = 'echo TASK D completed!'
    )

    task_a.set_downstream(task_b)
    task_a.set_downstream(task_c)

    task_d.set_upstream(task_b)
    task_d.set_upstream(task_c)


# Go to the main Airflow page and refresh

# Observe that our DAG now has tags(Downstrean and Upstream)

# Click on the DAG -> Click "Grid View"

# Grid view has additional tasks

# Goto the "Graph View" and observe its flow

# Trigger the Graph

# Stay on the "Graph" view - show how the colors change

# Go to the "Grid" view (easier to see logs here)

# Now click on the "taskA" -> click on "Log"
# Now scroll down a bit we can observe we have succesfully printed 
#  INFO - TASK A has started!
#  INFO - TASK A printing 1
#  INFO - TASK A printing 2
#  INFO - TASK A printing 3
#  INFO - TASK A printing 4
#  INFO - TASK A printing 5
#  INFO - TASK A printing 6
#  INFO - TASK A printing 7
#  INFO - TASK A printing 8
#  INFO - TASK A printing 9
#  INFO - TASK A printing 10
#  INFO - TASK A has ended!

# Go back and click on the "taskB" -> click on "Log"

# Now scroll down a bit we can observe we have succesfully printed
# INFO - TASK B has started!
# INFO - TASK B has ended!

# Also observe the task b started and ended time there is a gap of 4-5 seconds

# Do the same with taskC and taskD of observing the logs

########################################################################
# 4 — Bitshift Operators
#######################################################################


# Just replace the last 5 lines of code and refresh the browser and re-run the DAG
# execute_multiple_tasks_03.py

# Please just add the task dependencies 

"""
with DAG(
    dag_id = 'executing_multiple_tasks',
    description = 'DAG with multiple tasks and dependencies',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = timedelta(days=1),
    catchup=False,
    tags = ['upstream', 'downstream']
) as dag:

    # Other code here ...

    task_a >> task_b
    task_ >> task_c

    task_d << task_b
    task_d << task_c

"""

# Go to the main Airflow page

# Click through to the executing_multiple_tasks DAG

# Go to the "Code" and show that we now have the new code

# Go to "Graph" and show that the it is the same graph as before

# Run the graph from right here manually

-----------------------------------------------------------------------------------


# Just replace the last 5 lines of code and refresh the browser and re-run the DAG

# Please just add the task dependencies 

"""
with DAG(
    dag_id = 'executing_multiple_tasks',
    description = 'DAG with multiple tasks and dependencies',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = timedelta(days=1),
    catchup=False,
    tags = ['upstream', 'downstream']
) as dag:

    # Other code here ...

    task_a >> [task_b, task_c]

    task_d << [task_b, task_c]
"""



# Click through to the executing_multiple_tasks DAG

# Go to the "Code" and show that we now have the new code

# Go to "Graph" and show that the it is the same graph as before

# Run the DAG from right here manually

----------------------

# Now show another way you can write this

"""
with DAG(
    dag_id = 'executing_multiple_tasks',
    description = 'DAG with multiple tasks and dependencies',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = timedelta(days=1),
    catchup=False,
    tags = ['upstream', 'downstream']
) as dag:

    # Other code here ...

    task_a >> [task_b, task_c]

    [task_b, task_c] >> task_d
"""






# Then finally show this

"""
with DAG(
    dag_id = 'executing_multiple_tasks',
    description = 'DAG with multiple tasks and dependencies',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = timedelta(days=1),
    catchup=False,
    tags = ['upstream', 'downstream']
) as dag:

    # Other code here ...

    task_a >> [task_b, task_c] >> task_d
"""



################################################################
# 5 -  BashOperator
###############################################################



# Create a new folder called bash_scripts under dags

# Place the scripts for taskA through taskG in that folder

# Now show the updated contents of executing_multiple_tasks_04.py

import os
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


DAGS_DIR = os.path.dirname(os.path.abspath(__file__))

default_args = {
   'owner' : 'loonycorn'
}

with DAG(
    dag_id = 'executing_multiple_tasks',
    description = 'DAG with multiple tasks and dependencies',
    default_args = default_args,
    start_date=datetime(2026, 1, 1),
    schedule = timedelta(days=1),
    catchup=False,
    tags = ['scripts', 'template search'],
    template_searchpath=[os.path.join(DAGS_DIR, "bash_scripts")],
) as dag:

    task_a = BashOperator(
        task_id = 'task_a',
        bash_command = 'task_a.sh'
    )

    task_b = BashOperator(
        task_id = 'task_b',
        bash_command = 'task_b.sh',
        skip_on_exit_code=99
    )

    task_c = BashOperator(
        task_id = 'task_c',
        bash_command = 'task_c.sh'
    )
    
    task_d = BashOperator(
        task_id = 'task_d',
        bash_command = 'task_d.sh'
    )

    task_e = BashOperator(
        task_id = 'task_e',
        bash_command = 'task_e.sh'
    )

    task_f = BashOperator(
        task_id = 'task_f',
        bash_command = 'task_f.sh'
    )

    task_g = BashOperator(
        task_id = 'task_g',
        bash_command = 'task_g.sh'
    )

    task_a >> task_b >> task_e

    task_a >> task_c >> task_f

    task_a >> task_d >> task_g



# Go to the browser and refresh the page 

# Go to the "Graph" view and observe the graph

# Run the DAG from here

# Task A, D, and G should be green (success) 
# - Click on each and hover over each and show

# Task C should be red, F should be orange 
# - Click on each and hover over each and show

# Task B and E should be pink 
# - Click on each and hover over each and show


################################################################
# 6 -  Clearing Task and Re-running
###############################################################


# Open up task_c.sh - Remove this likne

exit 130


# In the grid view, select the run that just had the failed and skipped tasks

# In "Task Instances" go to task_c -> hover over the refresh icon on the right and see that it clears the task

# Click on the refresh icon (clear the task)

# Notice on the left that Airflow starts re-running from that task

# Both task_c and task_f will now pass!

# Switch to the graph view and show the tasks have passed!

















