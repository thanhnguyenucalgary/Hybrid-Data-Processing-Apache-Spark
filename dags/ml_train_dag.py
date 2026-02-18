from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


SPARK_SUBMIT = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/venv/bin/spark-submit"
TRAIN_SCRIPT = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/processing/ml/train.py"

with DAG(
    dag_id="ml_train_model",
    start_date=datetime(2025, 11, 27),
    schedule=timedelta(seconds=20),
    catchup=False,
    max_active_runs=1,
    tags=["seng550", "ml"],
) as dag:

    run_training = BashOperator(
        task_id="train_linear_model",
        bash_command=f'"{SPARK_SUBMIT}" "{TRAIN_SCRIPT}"'
    )
