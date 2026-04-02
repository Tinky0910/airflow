from airflow.sdk import dag,task
from datetime import datetime,timedelta
'''if you change the same code again it will kepp incrementing the dag version liek v1,v2 etc.,

will mostluy dodnt do this in real world only in ddvelopment cycle.'''
@dag(
        dag_id = "versioned_dag" 
        )
def versioned_dag():  # if you dont mention dag_id function name become the dag name by default

    @task.python
    def first_task():
        print('fisrt task')
    @task.python
    def second_task():
        print('2nd task')
    @task.python
    def third_task():
        print('2nd task')
    @task.python
    def version_task():
        print('2nd task')
    
    task_1 = first_task()
    task_2 = second_task()
    task_3 = third_task()
    task_4 = version_task()
    
    task_1>>task_2>>task_3>>task_4
#instanitate dag
versioned_dag()
    