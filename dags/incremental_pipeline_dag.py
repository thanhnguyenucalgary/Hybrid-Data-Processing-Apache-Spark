from datetime import datetime, timedelta
from airflow import DAG
import os
from airflow.providers.standard.operators.bash import BashOperator

SPARK_SUBMIT_PATH = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/venv/bin/spark-submit"
SPARK_SCRIPT_PATH = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/incrementalsparkjob.py"

with DAG(
    dag_id='seng550_incremental_pipeline',
    start_date=datetime(2025, 11, 27, 0, 0, 0),
    schedule=timedelta(seconds=4), 
    max_active_runs=1,
    catchup=False,
) as dag:
    
    # 1. Remove the entire conflicting PYTHONPATH export
    spark_command = f"""
        "{SPARK_SUBMIT_PATH}" "{SPARK_SCRIPT_PATH}"
    """
    
    run_incremental_job = BashOperator(
        task_id='run_spark_aggregation_with_redis_check',
        bash_command=spark_command,
    )


