
#############Demo-05-PythonOperator ##############

# 1 — Basic PythonOperator (Hello World)
# 2 — Multiple Tasks and Dependencies
# 3 — Passing Parameters to PythonOperator

##################################################################
# 1 — Basic PythonOperator (Hello World)
###################################################################


# execute_python_operators.py 

from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner' : 'loonycorn'
}

def print_function():
    print("The simplest possible Python operator!")

with DAG(
    dag_id = 'execute_python_operators',
    description = 'Python operators in DAGs',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    catchup=False,
    tags = ['simple', 'python']
) as dag:

    python_task = PythonOperator(
        task_id = 'python_task',
        python_callable = print_function
    )



# Click on DAGs and refresh 

# Click on the "execute_python_operators" from the DAG list

# Goto "Graph View" observe there is one task which is a PythonOperator

# Unpause the DAG and wait for it to run through

# Now click on the  task "python_task" 

# click on "Logs" on the right side of the page

# Should be able to see the simplest possible Python operator!


##################################################################
# 2 — Multiple Tasks and Dependencies
###################################################################
# execute_python_operators_02.py


import time
from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner' : 'loonycorn'
}

def run_task_a():
    time.sleep(5)
    print("TASK A executed!")

def run_task_b():
    time.sleep(5)
    print("TASK B executed!")

def run_task_c():
    print("TASK C executed!")

def run_task_d():
    print("TASK D executed!")            

with DAG(
    dag_id = 'execute_python_operators',
    description = 'Python operators in DAGs',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    catchup=False,
    tags = ['dependencies', 'python']
) as dag:
    task_a = PythonOperator(
        task_id = 'task_a',
        python_callable = run_task_a
    )

    task_b = PythonOperator(
        task_id = 'task_b',
        python_callable = run_task_b
    )

    task_c = PythonOperator(
        task_id = 'task_c',
        python_callable = run_task_c
    )

    task_d = PythonOperator(
        task_id = 'task_d',
        python_callable = run_task_d
    )

    task_a >> [task_b, task_c]
    [task_b, task_c] >> task_d



# Refresh the browser 

# (Right Now we are in "Graph" view )

# Click on TRiggers to run the DAG - show the run on the Graph view

# Now switch to the Grid view to see the logs

# Now click on the "taskA"(Square green box) -> click on "Log"
# Now observe we have successfully printed TASK A executed!

# Now click on the "taskB"(Square green box) -> click on "Log"
# Now  we can observe we have successfully printed TASK B executed!

# Now click on the "taskC"(Square green box) -> click on "Log"
# Now s we can observe we have successfully printed TASK C executed!

# Now click on the "taskD"(Square green box) -> click on "Log"
# Now we can observe we have successfully printed TASK D executed!



##################################################################
# 3 — Passing Parameters to PythonOperator
###################################################################
# Shows how to pass arguments into Python functions.

# execute_python_operators_03.py
import time
from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner' : 'loonycorn'
}

def greet_hello(name):
    print(f"Hello, {name}!")

def greet_hello_with_city(name, city):
    print(f"Hello, {name} from {city}!")

with DAG(
    dag_id = 'execute_python_operators',
    description = 'Python operators in DAGs with parameters',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = '@daily',
    catchup=False,
    tags = ['parameters', 'python']
) as dag:
    task_a = PythonOperator(
        task_id = 'greet_hello',
        python_callable = greet_hello,
        op_kwargs={'name': 'Desmond'}
    )

    task_b = PythonOperator(
        task_id = 'greet_hello_with_city',
        python_callable = greet_hello_with_city,
        op_kwargs={'name': 'Louise', 'city': 'Seattle'}
    )


    task_a >> task_b

# Refresh the browser 

# Now switch to the Graph view 

# Click on TRiggers to run the DAG - show the run on the Graph view

# Now click on the "taskA"(Square green box) -> click on "Log"
# Now observe we have successfully printed Hello, Desmond!

# Now click on the "taskB"(Square green box) -> click on "Log"
# Now  we can observe we have successfully printed Hello, Louise from Seattle

# Just to show that we can access all these details in the graph view itself





