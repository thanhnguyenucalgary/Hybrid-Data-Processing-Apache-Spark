import redis 
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from pyspark import SparkConf
import csv
import os

BASE_DIR = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/"
def main():

    conf = SparkConf()
    conf.set("spark.driver.host", "127.0.0.1")
    conf.set("spark.driver.bindAddress", "127.0.0.1")
    conf.set("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")

    spark = SparkSession.builder \
        .appName("BatchInference") \
        .config(conf=conf) \
        .getOrCreate()  
    # Redis connection (after Spark is started so we can call spark.stop() on failures)
    try:
        r = redis.Redis(host='localhost', port=6379, db=0)
        r.ping()
    except Exception as e:
        print(f"ERROR: Unable to connect to Redis: {e}")
        spark.stop()
        return
    # Load trained model
    # If there is no model path, wait or skip gracefully.
    model_path = os.path.join(BASE_DIR, "processing/ml/model/")
    if not os.path.exists(model_path):
        print(f"Model path not found: {model_path}")
        spark.stop()
        return

    # Try to load the model with retries — loading can fail if training is deleting/rewriting files concurrently
    model = None
    load_attempts = 5
    import time
    for attempt in range(1, load_attempts + 1):
        try:
            model = PipelineModel.load(model_path)
            break
        except Exception as e:
            print(f"Attempt {attempt} — Failed to load model: {e}")
            if attempt < load_attempts:
                print("Retrying in 1s...")
                time.sleep(1)
            else:
                print("Unable to load model after many attempts; exiting.")
                spark.stop()
                return
    #get the categories from orders.csv.csv
    header = []
    with open("/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/orders.csv.csv", 'r', newline='', encoding='utf-8') as file:
        csv_reader = csv.reader(file)
        header = next(csv_reader)  # Read the header row

    # Exclude non-category columns
    exclude_cols = ['order_id', 'order_dow', 'order_hour_of_day', 'days_since_prior_order']
    categories = [c for c in header if c not in exclude_cols]

    days_df = spark.createDataFrame([(i,) for i in range(7)], ['day_of_week'])
    hours_df = spark.createDataFrame([(i,) for i in range(24)], ['hour_of_day'])
    categories_df = spark.createDataFrame([(c,) for c in categories], ['category'])

    input_df = days_df.crossJoin(hours_df).crossJoin(categories_df)
    
    # Predict
    try:
        predictions_df = model.transform(input_df)
    except Exception as e:
        print(f"ERROR: Model transform failed: {e}")
        spark.stop()
        return
    print("Sample predictions:")
    print(predictions_df.show(5))
    #Print model accuracy if possible
    # Save predictions to Redis

    try:
        for row in predictions_df.collect():
            key = f"{row['day_of_week']}_{row['hour_of_day']}_{row['category']}"
            # Convert prediction value to str to be robust for Redis set
            r.set(key, str(row['prediction']))
    except Exception as e:
        print(f"ERROR: Failed writing predictions to Redis: {e}")
        spark.stop()
        return
    spark.stop()
if __name__ == "__main__":
    main()

