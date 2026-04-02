from airflow.sdk import dag,task
from datetime import datetime,timedelta

'''there are two ways to use xcoms, one is default, another is manual, default for simeple dags,
and manual for complex'''
@dag(
        dag_id = "xcom_auto_dag" 
        )
def xcom_auto_dag():  # if you dont mention dag_id function name become the dag name by default

    @task.python
    def first_task():
        fetch_data = {"data":[1,2,3]}
        return fetch_data
        
    @task.python
    def second_task(data:dict):
        fetch_data = data['data']
        transform_data = fetch_data*2
        trans_dict = {"dict":transform_data}
        return trans_dict

        
    @task.python
    def third_task(data:dict):
        load_data = data
        return load_data
    
    task_1 = first_task()
    task_2 = second_task(task_1) # we don't need define dependency, cause we are giving as args, so task2 know task1 is need to run before it
    task_3 = third_task(task_2)
    
  
#instanitate dag
xcom_auto_dag()
    