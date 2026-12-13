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