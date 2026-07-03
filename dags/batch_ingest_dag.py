"""
batch_ingest_dag.py - Airflow DAG for daily batch ingestion.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

# Ensure scripts directory is in path
sys.path.insert(0, '/opt/airflow/scripts')

from batch_ingest import run_batch_ingest
from alerting import on_failure_callback

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': on_failure_callback,
}

with DAG(
    dag_id='batch_earthquake_ingest',
    default_args=default_args,
    description='Daily ingestion of EMSC earthquake data',
    schedule_interval='@daily',
    start_date=datetime(2026, 6, 25),
    catchup=True,
    max_active_runs=3,
    tags=['ingestion', 'batch'],
) as dag:

    def execute_batch(**kwargs):
        # Data interval represents the day we are pulling data for
        execution_date = kwargs['data_interval_start']
        end_date = kwargs['data_interval_end']
        
        start_str = execution_date.strftime('%Y-%m-%dT%H:%M:%S')
        end_str = end_date.strftime('%Y-%m-%dT%H:%M:%S')
        
        result = run_batch_ingest(start_str, end_str)
        print(f"Batch Ingest Result: {result}")
        return result

    ingest_task = PythonOperator(
        task_id='fetch_and_store_batch',
        python_callable=execute_batch,
        provide_context=True,
    )

    ingest_task
