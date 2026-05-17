# Import libraries
from airflow import DAG
from airflow.operators.python import PythonOperator
# from airflow.operators.bash import BashOperator
# from airflow.operators.email import EmailOperator
from datetime import datetime
# importing function from python script
from stock_pipeline import run_pipeline
from stock_pipeline import loaded_data_quality_validation


# define default arguments from the DAG
with DAG(
    dag_id='stock_prices_pipeline',
    start_date=datetime(2026, 5, 16),
    schedule='@daily',
    catchup=False,  # catchup from previous dates/runs
    tags=['stock', 'apex'],
) as dag:
    t1 = PythonOperator(  # task1
        task_id='run_pipeline',
        python_callable=run_pipeline,
    )
    t2 = PythonOperator(
        task_id='data_validation',
        python_callable=loaded_data_quality_validation,
    )

# Task dependency
    t1 >> t2
