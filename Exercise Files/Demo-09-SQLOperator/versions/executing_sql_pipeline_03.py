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

    # Drop table if exists
    drop_table = SQLExecuteQueryOperator(
        task_id="drop_table",
        conn_id="my_sqlite_conn",
        sql="DROP TABLE IF EXISTS users;",
    )

    # Create table
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="my_sqlite_conn",
        sql="""
        CREATE TABLE users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name VARCHAR(50) NOT NULL,
            age INTEGER NOT NULL,
            city VARCHAR(50),
            is_active INTEGER DEFAULT 1,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """,
    )

    # Insert first batch
    insert_values_1 = SQLExecuteQueryOperator(
        task_id="insert_values_1",
        conn_id="my_sqlite_conn",
        sql="""
        INSERT INTO users (name, age, is_active) VALUES
        ('Julie',30,0),
        ('Peter',55,1),
        ('Emily',37,0),
        ('Katrina',54,0),
        ('Joseph',27,1);
        """,
    )

    # Insert second batch
    insert_values_2 = SQLExecuteQueryOperator(
        task_id="insert_values_2",
        conn_id="my_sqlite_conn",
        sql="""
        INSERT INTO users (name, age) VALUES
        ('Harry',49),
        ('Nancy',52),
        ('Elvis',26),
        ('Mia',20);        
        """,

    )

    # Delete inactive users
    delete_values = SQLExecuteQueryOperator(
        task_id="delete_values",
        conn_id="my_sqlite_conn",
        sql="DELETE FROM users WHERE is_active = 0;",
    )

    # Update city
    update_values = SQLExecuteQueryOperator(
        task_id="update_values",
        conn_id="my_sqlite_conn",
        sql="UPDATE users SET city='Seattle';",
    )

    display_result = SQLExecuteQueryOperator(
        task_id="display_result",
        conn_id="my_sqlite_conn",
        sql="SELECT * FROM users",
        do_xcom_push=True,
        handler=lambda cursor: cursor.fetchall(),
        show_return_value_in_logs=True,
    )

    drop_table >> create_table >> [insert_values_1, insert_values_2] \
        >> delete_values >> update_values >> display_result

