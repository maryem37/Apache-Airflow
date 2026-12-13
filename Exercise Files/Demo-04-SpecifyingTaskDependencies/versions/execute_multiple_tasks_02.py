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