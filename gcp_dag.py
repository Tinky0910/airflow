from airflow import dag,task
from datetime import datetime
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsterJobOperator


@dag  (dag_id = 'gcp_dag',
       start_time =(2025,1,1),
       schedule = "none",
       catchup = False)


def bq_procedure():
   BigQueryInsterJobOperator(
      task_id = 'call procedure',
      location = 'us',
      configuartion ={
         "query":{
            "query":"call 'gfiber-x-data-migration.test_dataset();'",
            "useLegacySql": False,
         }
      },
   )
bq_procedure()
