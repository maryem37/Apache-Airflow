####################### Demo-SQL_Operator ###############

# 1 — Create SQLite Database for Airflow
# 2 — Configure Airflow Database Connection
# 3 — Create First SQL Pipeline (Create Table)
# 4 — Insert Data Using SQL Operators
# 5 — SQL Pipeline Example
# 6 — Using Airflow Variables
# 7 — Executing SQL From External Files
# 8 — SQL Join Pipeline

######################################################################
# 1 — Create SQLite Database for Airflow
######################################################################

# Create the SQLite database Airflow will connect to.
# Let this be 2nd terminal because in 1st one we are running the Airflow 

# Make sure you are inside your environment and airflow 

> cd ~/airflow/

# Create a database
> mkdir database

> cd database

# Now create a sqlite database
> touch my_sqlite.db

# Connect to sqlite database
> sqlite3 my_sqlite.db

# lets Verify the databases and tables in sqlite:

> .databases

> .tables
# We have one database and no tables

######################################################################
# 2 — Configure Airflow Database Connection
######################################################################

# Now let's setup a connection to sqlite
# Goto "http://localhost:8080"
# Click on the "Admin" tab in the left navigation bar.
# Click on "Connections" 
# Click on "Add connections"
# Click on the "Create" button on the right side of the page.

# Click on the Connection Type dropdown

# There will be NO SQLite connection type
# In Airflow 3, the SQLite provider is no longer bundled by default. Connection types are registered by their provider packages, so if the provider isn't installed, the connection type won't appear in the UI dropdown.

# Switch to the terminal window and stop Airflow (Ctrl + C)

pip install apache-airflow-providers-sqlite

# Start Airflow

airflow standalone


# Back to the UI Admin -> Connections

Conn Id: my_sqlite_conn
Conn Type: sqlite
Host: /Users/loonycorn/airflow/database/my_sqlite.db

# Note: "my_sqlite.db" is a sqlite DB which we just created

# Click "Save"


##################################################################
# 3 — Create First SQL Pipeline (Create Table)
##################################################################

# https://airflow.apache.org/docs/apache-airflow-providers-sqlite/stable/_api/airflow/providers/sqlite/operators/sqlite/index.html

# executing_sql_pipeline_01.py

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

# Refresh the browser and Click on the dag  "sql_pipeline"

# Unpause the DAG it will run

# Click on the task and check the logs

# Go back to the  2nd terminal and run these commands to verify

> .tables

> .schema users

> SELECT * FROM users;

##################################################################
# 4 — Insert Data Using SQL Operators
##################################################################

# executing_sql_pipeline.py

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

# Back to the UI, Refresh the browser 

# Show the "Graph" view

# Trigger the DAG (if the insert_values throws an error, re-run the DAG)

# Switch back to grid view

# Click on the "display_result" task and show both

# Logs
# XCom

--------------------

# Switch to the 2nd terminal window

> SELECT * FROM users;

# 1|Harry|49|1|2026-03-10 12:29:01
# 2|Nancy|52|1|2026-03-10 12:29:01
# 3|Elvis|26|1|2026-03-10 12:29:01
# 4|Mia|20|1|2026-03-10 12:29:01
# 5|Julie|30|0|2026-03-10 12:29:01
# 6|Peter|55|1|2026-03-10 12:29:01
# 7|Emily|37|0|2026-03-10 12:29:01
# 8|Katrina|54|0|2026-03-10 12:29:01
# 9|Joseph|27|1|2026-03-10 12:29:01


##################################################################
# 5 —  SQL Pipeline Example
##################################################################
# executing_sql_pipeline_03.py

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


# Go to the Graph View

# Trigger the DAG

> SELECT * FROM users;

# 2|Peter|55|Seattle|1|2023-04-23 04:56:32
# 5|Joseph|27|Seattle|1|2023-04-23 04:56:32
# 6|Harry|49|Seattle|1|2023-04-23 04:56:45
# 7|Nancy|52|Seattle|1|2023-04-23 04:56:45
# 8|Elvis|26|Seattle|1|2023-04-23 04:56:45
# 9|Mia|20|Seattle|1|2023-04-23 04:56:45



