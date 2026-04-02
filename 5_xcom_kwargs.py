from airflow.sdk import dag,task
from datetime import datetime,timedelta

'''there are two ways to use xcoms, one is default, another is manual, default for simeple dags,
and manual for complex,... this is manul by using xcom task instance'''
@dag(
        dag_id = "xcom_kwargs_dag" 
        )
def xcom_kwargs_dag():  # if you dont mention dag_id function name become the dag name by default

    @task.python
    def first_task(**kwargs):
        #extracting the ti from kwargs to push xcom manually
        ti = kwargs['ti']
        print("extracting the data")
        fetch_data = {"data":[1,2,3]}
       
        ti.xcom_push(key="return_value",value=fetch_data)
        
        
    @task.python
    def second_task(**kwargs):
        ti = kwargs['ti']
        print('tarnsforming the data')
        #pullling xcoms pushed by fisrt task
        fetch_data = ti.xcom_pull(task_ids="first_task",key='return_value')['data']
        transform_data = fetch_data*2
        trans_dict = {"dict":transform_data}
        #pushig the task 2 to by xcom to task 3
        ti.xcom_push(key='return_value',value='trans_dict')
        
    @task.python
    def third_task(**kwargs):
        ti = kwargs['ti']
        print('loading the data')
        #pulling from task2 by xcom
        
        load_data = ti.xcom_pull(task_ids="second_task",key='return_value')
        return load_data
    
    ## Defining task dependencies
    task_1 = first_task()
    task_2 = second_task()
    task_3 = third_task()
    
    task_1>>task_2>>task_3
  
#instanitate dag
xcom_kwargs_dag()
    