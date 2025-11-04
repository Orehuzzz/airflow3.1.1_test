from airflow.sdk import dag, task
from datetime import datetime

@dag(start_date=datetime(2023, 1, 1), schedule=None)
def new_style_dag():
    
    @task
    def hello_world():
        print("Hello, World!")

    # Вызов функции превращает её в задачу
    hello_world()

# Создание DAG происходит просто вызовом функции
dag = new_style_dag()