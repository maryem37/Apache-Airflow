from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

default_args = {
    'owner': 'loonycorn'
}

with DAG(
    dag_id='sql_pipeline',
    description='Pipeline using SQL operators',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule='@once',
    catchup=False,
    tags=['pipeline', 'sql']
) as dag:

    create_table = SQLExecuteQueryOperator(
        task_id='create_table',
        sql="""
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY,
                name VARCHAR(50) NOT NULL,
                age INTEGER NOT NULL,
                is_active BOOLEAN DEFAULT true,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
        conn_id='my_sqlite_conn' 
    )