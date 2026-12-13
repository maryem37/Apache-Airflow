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