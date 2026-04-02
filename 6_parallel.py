from airflow.sdk import dag,task
from datetime import datetime,timedelta

'''there are two ways to use xcoms, one is default, another is manual, default for simeple dags,
and manual for complex,... this is manul by using xcom task instance'''
@dag(
        dag_id = "parallel_dag" 
        )
def parallel_dag():  # if you dont mention dag_id function name become the dag name by default

    @task.python
    def first_task(**kwargs):
        #extracting the ti from kwargs to push xcom manually
        ti = kwargs['ti']
        print("extracting the data")
        fetch_data = {"data":[1,2,3],
                      "db_data":[4,5,6],
                      "gcp_data":[7,8,9]}
       
        ti.xcom_push(key="return_value",value=fetch_data)
        
        
    @task.python
    def second_task(**kwargs):
        ti = kwargs['ti']
        print('tarnsforming the data')
        #pullling xcoms pushed by fisrt task
        fetch_data = ti.xcom_pull(task_ids="first_task",key='return_value')['data']
        transform_data = [i*10 for i in fetch_data]
        trans_api = {"dict":transform_data}
        print(trans_api)
        #pushig the task 2 to by xcom to task 3
        ti.xcom_push(key='return_value',value='trans_api')

    @task.python
    def third_task(**kwargs):
        ti = kwargs['ti']
        print('tarnsforming the data')
        #pullling xcoms pushed by fisrt task
        fetch_data = ti.xcom_pull(task_ids="first_task",key='return_value')['db_data']
        transform_data = [i*100 for i in fetch_data]
        trans_db = {"dict":transform_data}
        print(trans_db)
        #pushig the task 2 to by xcom to task 3
        ti.xcom_push(key='return_value',value='trans_db')
    
    @task.python
    def fourth_task(**kwargs):
        ti = kwargs['ti']
        print('tarnsforming the data')
        #pullling xcoms pushed by fisrt task
        fetch_data = ti.xcom_pull(task_ids="first_task",key='return_value')['gcp_data']
        transform_data = [i*1000 for i in fetch_data]
        trans_gcp = {"dict":transform_data}
        print(trans_gcp)
        #pushig the task 2 to by xcom to task 3
        ti.xcom_push(key='return_value',value='trans_gcp')
        
    @task.python
    def load_task(**kwargs):
        ti = kwargs['ti']
        print('loading the data')
        #pulling from task2 by xcom
        data = ti.xcom_pull(task_ids="second_task",key='return_value')
        db_data = ti.xcom_pull(task_ids="third_task",key='return_value')
        gcp_data = ti.xcom_pull(task_ids="fourth_task",key='return_value')
       
        return data,db_data,gcp_data
    @task.bash
    def bash_task(**kwargs):     #sam as above but using bash
        ti = kwargs['ti']
        print('loading the data')
        #pulling from task2 by xcom
        data = ti.xcom_pull(task_ids="second_task")
        db_data = ti.xcom_pull(task_ids="third_task")
        gcp_data = ti.xcom_pull(task_ids="fourth_task")
       
        return f"echo loaded data {data},{db_data},{gcp_data}"
    
    ## Defining task dependencies
    task_1 = first_task()
    task_2 = second_task()
    task_3 = third_task()
    task_4 = fourth_task()
    task_5 = load_task()
    bash = bash_task
    
    task_1>>[task_2,task_3,task_4]>>task_5>>bash
  
#instanitate dag
parallel_dag()
    