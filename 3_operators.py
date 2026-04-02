from airflow.sdk import dag,task
from datetime import datetime,timedelta
from airflow.operators.bash import BashOperator


'''dagbag_import_timeout = 30.0, it wil scan daga folder every 30 seconds and show it airflow
basically dagfileprocessor will parse dag foler files every 30 sec, we can change that

what ever you write in dag foler will automatically sync in docker, because we
have similiar strycutre'''
@dag(
        dag_id = "bash_operator" 
        )
def bash_operator():  # if you dont mention dag_id function name become the dag name by default

    @task.python
    def first_task():
        print('fisrt task')
    @task.python
    def second_task():
        print('2nd task')
    @task.bash
    def modern_bash():
        return "echo hola"
    bash_task_oldschool = BashOperator(
    task_id = "bash_task_oldschool",
    bash_command = "echo hola old scholl",
    )
    
    
    task_1 = first_task()
    task_2 = second_task()
    task_3 = modern_bash()
    task4 = bash_task_oldschool
    
    task_1>>task_2>>task_3>>task4
#instanitate dag
bash_operator()
    