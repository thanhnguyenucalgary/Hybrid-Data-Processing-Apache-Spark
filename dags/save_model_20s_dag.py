from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


SPARK_SUBMIT = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/venv/bin/spark-submit"
TRAIN_SCRIPT = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/processing/ml/model_every20s_redis.py"


with DAG(
    dag_id="save_model_to_redis_every_seconds",
    start_date=datetime(2025, 11, 27),
    schedule=timedelta(seconds=20),
    catchup=False,
    max_active_runs=1,
) as dag:

    run_training = BashOperator(
        task_id="save_model_to_redis_every_seconds",
        bash_command=f'"{SPARK_SUBMIT}" "{TRAIN_SCRIPT}"',
        retries=1,
        retry_delay=timedelta(seconds=10)
    )
