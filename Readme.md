Root directory: /Users/chithanhnguyen/Desktop/SENG 550/Assignment 3

Part 0:
file:

- spit.py: Read the orders.csv.csv and sort by day
- redis: last_processed_data variable. Initially the redis DB is empty, one you run the incrementalsparkjob.py for the first time the value will be -1 indicate there is no processed data, after adding raw/0, raw/1, /raw/2 the value should be update to 2 and the more data in the raw folder, last_processed_data will be updated to reflect what is the last processed day.

Part 1:

- sparkjob.py:
  - Path: Root directory
  - process data using pyspark and store it in processing/full/processed/orders.csv
- Processed data output: processing/full/data/processed/orders.csv

Part 2:

- incrementalsparkjob.py: read the raw data from folder: part1/data/incremental
- incremental_pipeline_dag.py: run incrementalsparkjob.py for every 4 seconds
- Process data output: processing/incremental/data/orders.csv: all data are aggregated in the order of day, time

Part 3:

- train.py :
  - Path: under processing/ml/train/py
  - train the model given input from process data output from Part 2
- ml_train_dag.py:
  - Path: dags/ml_train_dag.py
  - run train.py for every 20 seconds and save the model under processing/ml/model
- inference.py: Path:
  - processing/ml/inference.py:
  - responsible to call the model and run spark session to get the prediction from model
  - Command: python processing/ml/inference.py date hour category

Part 4:

- model_every20s_redis:
  - Path: processing/ml/model_every20s_redis.py
  - responsible to save the data intop redis DB. After the database size is 1+7x24x134=22513 as there is last_processed_day value, 7 days, 24 hours and 134 categories
- save_model_20s_dag:
  - path: dags/save_save_model_20s_dag
  - run the model_every20s_redis for every second
- inference_catched.py: Path:
  - processing/ml/inference_catched.py
  - Command: python processing/ml/inference_catched.py date hour category

Part 5:
See the PDF document for the answer for question 5
