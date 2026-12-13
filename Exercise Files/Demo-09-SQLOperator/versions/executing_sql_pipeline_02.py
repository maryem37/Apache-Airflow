from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

default_args = {
    "owner": "loonycorn"
}

with DAG(
    dag_id="sql_pipeline",
    description="Pipeline using SQL operators",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@once",
    catchup=False,
    tags=["pipeline", "sql"],
) as dag:

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="my_sqlite_conn",
        sql="""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY,
            name VARCHAR(50) NOT NULL,
            age INTEGER NOT NULL,
            is_active BOOLEAN DEFAULT true,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
    )

    insert_values_1 = SQLExecuteQueryOperator(
        task_id="insert_values_1",
        conn_id="my_sqlite_conn",
        sql="""
        INSERT INTO users (name, age, is_active) VALUES 
            ('Julie', 30, false),
            ('Peter', 55, true),
            ('Emily', 37, false),
            ('Katrina', 54, false),
            ('Joseph', 27, true);
        """
    )

    insert_values_2 = SQLExecuteQueryOperator(
        task_id="insert_values_2",
        conn_id="my_sqlite_conn",
        sql="""
        INSERT INTO users (name, age) VALUES 
            ('Harry', 49),
            ('Nancy', 52),
            ('Elvis', 26),
            ('Mia', 20);
        """
    )

    display_result = SQLExecuteQueryOperator(
        task_id="display_result",
        conn_id="my_sqlite_conn",
        sql="SELECT * FROM users",
        do_xcom_push=True,
        handler=lambda cursor: cursor.fetchall(),
        show_return_value_in_logs=True,
    )

    create_table >> [insert_values_1, insert_values_2] >> display_result
