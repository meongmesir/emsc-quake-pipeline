"""
data_quality_dag.py - Airflow DAG for daily data quality checks.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys

sys.path.insert(0, '/opt/airflow/scripts')
from data_quality import run_data_quality_check
from alerting import on_failure_callback

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': on_failure_callback,
}

with DAG(
    dag_id='data_quality_check',
    default_args=default_args,
    description='Daily data quality checks',
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['quality', 'monitoring'],
) as dag:

    def check_raw_events():
        result = run_data_quality_check('raw_earthquake_events')
        print(f"DQ Result: {result}")

    dq_task = PythonOperator(
        task_id='check_raw_earthquake_events',
        python_callable=check_raw_events,
    )

    dq_task
