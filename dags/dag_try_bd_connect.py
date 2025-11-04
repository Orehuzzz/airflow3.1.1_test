from airflow.sdk import task, dag, task_group
from datetime import datetime
import pendulum 
import sys


@dag(dag_id='check_data_from_csv_xlsx', 
     schedule='*/30 * * * *',
     start_date=pendulum.datetime(2025, 1, 1, tz='UTC'),
     catchup=False,
     tags=['silver', 'from_csv_to_db'])

def data_processing_pipeline():
    import pandas as pd 
    """
    Читаем данные из csv и excel  

    """

    @task_group(group_id='EXTRACT')
    def extraction_group():

        @task
        def take_csv(**context): 
            csv_file = pd.read_csv('./dags/comments.csv', sep=';')
            context['ti'].xcom_push(key='csv_file', value=csv_file.to_dict(orient='records'))
            return csv_file

        @task 
        def take_xlsx(**context):
            import openpyxl
            xlsx_file = pd.read_excel('./dags/users.xlsx')
            context['ti'].xcom_push(key='xlsx_file', value=xlsx_file.to_dict(orient='records'))
            return xlsx_file

        @task
        def take_api(**context):
            import requests
            api_data = requests.get('https://jsonplaceholder.typicode.com/posts')
            df = pd.DataFrame(api_data.json())
            context['ti'].xcom_push(key='api_file', value=df.to_dict(orient='records'))
            return df

        csv_task = take_csv()
        excel_task = take_xlsx()
        api_task = take_api()
        return[csv_task, excel_task, api_task]


    extraction_tasks = extraction_group()
        

dag = data_processing_pipeline()


    
