############## Demo-cross_task_communication ###################



############################################################
# 1. Automatic cross-task communication
############################################################

# cross_task_communication_01.py

from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner' : 'loonycorn'
}

def increment_by_1(counter):
    print(f"Count {counter}!")

    return counter + 1


def multiply_by_100(counter):
    print(f"Count {counter}!")

    return counter * 100

with DAG(
    dag_id = 'cross_task_communication',
    description = 'Cross-task communication with XCom',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = None,
    tags = ['xcom', 'python']
) as dag:
    task_a = PythonOperator(
        task_id = 'increment_by_1',
        python_callable = increment_by_1,
        op_kwargs={'counter': 100}
    )

    task_b = PythonOperator(
        task_id = 'multiply_by_100',
        python_callable = multiply_by_100,
        op_kwargs={'counter': 9}
    )


    [task_a, task_b]


# Goto browser and refresh
# Click on the "cross_task_communication"

# Click on the grid view, We can see now 2 tasks
# unpause the DAG 

# Goto "Graph View" and show the Graph
# Trigger the run and show the completion

# Go to the "Grid" view

# Click on the task "increament_by_1" Click on "XCom" value is 101

# Click on the task "multiply_by_100" Click on "XCom" value is 900


############################################################
# 2. Manually Pushing Values to XCom
############################################################

# cross_task_communication_02.py

from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner' : 'loonycorn'
}

def increment_by_1(counter, ti):
    print(f"Count {counter}!")

    ti.xcom_push(key='incremented_counter', value=counter + 1)


def multiply_by_100(counter, ti):
    print(f"Count {counter}!")

    ti.xcom_push(key='multiplied_counter', value=counter * 100)


with DAG(
    dag_id = 'cross_task_communication',
    description = 'Cross-task communication with XCom',
    default_args = default_args,
    start_date = datetime(2026, 1, 1),
    schedule = None,
    tags = ['xcom', 'python']
) as dag:
    task_a = PythonOperator(
        task_id = 'increment_by_1',
        python_callable = increment_by_1,
        op_kwargs={'counter': 100}
    )

    task_b = PythonOperator(
        task_id = 'multiply_by_100',
        python_callable = multiply_by_100,
        op_kwargs={'counter': 9}
    )


    [task_a, task_b]


# Goto browser and refresh
# Click on the "cross_task_communication"

# Click on the grid view, We can see now 2 task 

# Trigger the task

# Click on the task "increament_by_1" Click on "XCom" value is 101

# Click on the task "multiply_by_100" Click on "XCom" value is 900


############################################################
# 3. Accessing values in XCom
############################################################

# cross_task_communication_03.py

from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner': 'loonycorn'
}

def get_price(price):
    print(f"Original price: ${price}")

    return price

def apply_discount(ti):
    price = ti.xcom_pull(task_ids='get_price')

    discounted = price * 0.9
    
    print(f"Discount applied:     10%")
    print(f"Price after discount: ${discounted}")
    
    return discounted

def add_tax(ti):
    price = ti.xcom_pull(task_ids='apply_discount')
    taxed = price * 1.05

    print(f"Tax applied:        5%")
    print(f"Price after tax:    ${taxed:.2f}")

    return taxed

def print_final_price(ti):
    original = ti.xcom_pull(task_ids='get_price')
    final = ti.xcom_pull(task_ids='add_tax')

    print("----------------------------")
    print(f"Original price:     ${original}")
    print(f"Final price:        ${final:.2f}")
    print(f"Total adjustment:   ${final - original:.2f}")
    print("----------------------------")

with DAG(
    dag_id='cross_task_communication',
    description='Cross-task communication with XCom',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=['xcom', 'python']
) as dag:

    get_price_task = PythonOperator(
        task_id='get_price',
        python_callable=get_price,
        op_kwargs={'price': 100} 
    )

    apply_discount_task = PythonOperator(
        task_id='apply_discount',
        python_callable=apply_discount
    )

    add_tax_task = PythonOperator(
        task_id='add_tax',
        python_callable=add_tax
    )

    print_final_price_task = PythonOperator(
        task_id='print_final_price',
        python_callable=print_final_price
    )

    get_price_task >> apply_discount_task >> add_tax_task >> print_final_price_task

# Refresh the browser 

# Go to the cross_task_communication DAG

# Show the Graph view

# Trigger a run in the Graph View

# Show the Logs and then show the XCom value returned by the task


############################################################
# 4. Accessing values in XCom using custom keys
############################################################


# cross_task_communication_04.py


from datetime import datetime
from airflow.sdk import DAG

from airflow.providers.standard.operators.python import PythonOperator

default_args = {
    'owner': 'loonycorn'
}

def get_price(price, ti):
    print(f"Original price: ${price}")

    ti.xcom_push(key='original_price', value=price)

def apply_discount(ti):
    price = ti.xcom_pull(task_ids='get_price', key='original_price')
    discounted = price * 0.9

    print(f"Discount applied:     10%")
    print(f"Price after discount: ${discounted}")

    ti.xcom_push(key='discounted_price', value=discounted)

def add_tax(ti):
    price = ti.xcom_pull(task_ids='apply_discount', key='discounted_price')
    taxed = price * 1.05

    print(f"Tax applied:        5%")
    print(f"Price after tax:    ${taxed:.2f}")

    ti.xcom_push(key='taxed_price', value=taxed)

def print_final_price(ti):
    original = ti.xcom_pull(task_ids='get_price', key='original_price')
    final = ti.xcom_pull(task_ids='add_tax', key='taxed_price')
    
    print("----------------------------")
    print(f"Original price:     ${original}")
    print(f"Final price:        ${final:.2f}")
    print(f"Total adjustment:   ${final - original:.2f}")
    print("----------------------------")

with DAG(
    dag_id='cross_task_communication',
    description='Cross-task communication with XCom',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=['xcom', 'python']
) as dag:
    get_price_task = PythonOperator(
        task_id='get_price',
        python_callable=get_price,
        op_kwargs={'price': 100}
    )

    apply_discount_task = PythonOperator(
        task_id='apply_discount',
        python_callable=apply_discount
    )

    add_tax_task = PythonOperator(
        task_id='add_tax',
        python_callable=add_tax
    )

    print_final_price_task = PythonOperator(
        task_id='print_final_price',
        python_callable=print_final_price
    )

    get_price_task >> apply_discount_task >> add_tax_task >> print_final_price_task

# Refresh the browser 

# Go to the cross_task_communication DAG

# Show the Graph view

# Trigger a run in the Graph View

# Show the Logs and then show the XCom value returned by the task




























