"""
ml_training_dag.py - Airflow DAG for weekly ML model training.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import sys

sys.path.insert(0, '/opt/airflow/scripts')
from ml_training import run_training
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
    dag_id='ml_training_pipeline',
    default_args=default_args,
    description='Weekly training of DBSCAN and Isolation Forest models',
    schedule_interval='@weekly',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['ml', 'training'],
) as dag:

    check_data_sufficient = EmptyOperator(task_id='check_data_sufficient')
    run_enrichment_batch = EmptyOperator(task_id='run_enrichment_batch')
    
    def train_models_func():
        result = run_training()
        if result.get('status') == 'FAILED':
            raise Exception(f"Training failed: {result.get('reason')}")
        return result

    train_models = PythonOperator(
        task_id='train_models',
        python_callable=train_models_func,
    )
    
    validate_model_output = EmptyOperator(task_id='validate_model_output')

    check_data_sufficient >> run_enrichment_batch >> train_models >> validate_model_output
