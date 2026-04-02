from airflow.sdk import dag,task
from datetime import datetime,timedelta
'''dagbag_import_timeout = 30.0, it wil scan daga folder every 30 seconds and show it airflow
basically dagfileprocessor will parse dag foler files every 30 sec, we can change that

what ever you write in dag foler will automatically sync in docker, because we
have similiar strycutre'''
@dag(
        dag_id = "first_dag" 
        )
def first_dag():  # if you dont mention dag_id function name become the dag name by default

    @task.python
    def first_task():
        print('fisrt task')
    @task.python
    def second_task():
        print('2nd task')
    @task.python
    def third_task():
        print('2nd task')
    
    task_1 = first_task()
    task_2 = second_task()
    task_3 = third_task()
    
    task_1>>task_2>>task_3
#instanitate dag
first_dag()
    