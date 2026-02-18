import os
import redis
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import SparkConf

# --- Configuration ---
REDIS_HOST = 'localhost'
REDIS_PORT = 6379
REDIS_KEY = 'last_processed_day'
RAW_DATA_PATH = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/part1/data/incremental/raw"
PROCESSED_DATA_PATH = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/processing/incremental/data"


def get_spark_session(app_name):
    """Initializes and returns a SparkSession with local driver configuration."""
    conf = SparkConf()
    conf.set("spark.driver.host", "127.0.0.1")
    conf.set("spark.driver.bindAddress", "127.0.0.1")
    # Add this to prevent Hadoop/File commit errors on local Mac execution
    conf.set("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
    
    return (
        SparkSession.builder
        .appName(app_name)
        .config(conf=conf) 
        .getOrCreate()
    )
def aggregate_all_processed(spark):
    processed_dirs = sorted(
        [
            os.path.join(PROCESSED_DATA_PATH, d)
            for d in os.listdir(PROCESSED_DATA_PATH)
            if d.startswith("orders_")
        ],
        key=lambda x: int(os.path.basename(x).split("_")[1])
    )

    print("Processed directories found for aggregation:", processed_dirs)

    if not processed_dirs:
        print("No processed data found to aggregate.")
        return

    # Read all processed folders
    df_list = []
    for d in processed_dirs:
        df_list.append(spark.read.csv(d, header=True, inferSchema=True))

    # Combine all into one DF
    final_df = df_list[0]
    for df in df_list[1:]:
        final_df = final_df.unionByName(df)

    # Output path for single CSV
    final_output = os.path.join(PROCESSED_DATA_PATH, "orders.csv")

    # Write aggregated file
    final_df.coalesce(1).write.option("header", True).mode("overwrite").csv(final_output)


   

def process_incremental_data():
    spark = get_spark_session("IncrementalDataAggregation")
    # 1. Connect to Redis
    try:
        r = redis.StrictRedis(host=REDIS_HOST, port=REDIS_PORT, db=0, decode_responses=True)
        r.ping()
    except redis.exceptions.ConnectionError as e:
        print(f"ERROR: Could not connect to Redis: {e}")
        return
    
    # 2. Identify Raw Data Days
    Raw_days = [d for d in range(7)
                if os.path.exists(f"{RAW_DATA_PATH}/{d}/orders_{d}.csv")]
    print("Raw data days available:", Raw_days)

    # 3. Get last processed day from Redis
    if r.exists(REDIS_KEY):
        last_processed_dow = int(r.get(REDIS_KEY))
    else:
        last_processed_dow = -1  # nothing processed yet

    # 4. Determine new days to process
    new_days = [d for d in Raw_days if d > last_processed_dow]

    if not new_days:
        print("No new data found.")
        return
    
    print("Processing new days:", new_days)


    for day in new_days:
        file_path = f"{RAW_DATA_PATH}/{day}/orders_{day}.csv"

        df = spark.read.csv(file_path, header=True, inferSchema=True)

        category_cols = [
            c for c in df.columns
            if c not in ['order_id', 'order_dow', 'order_hour_of_day', "days_since_prior_order"]
        ]

        exprs = ",".join([f"'{c}', `{c}`" for c in category_cols])

        long_df = df.select(
            "order_dow",
            "order_hour_of_day",
            F.expr(f"stack({len(category_cols)}, {exprs}) as (category, items_count)")
        )

        agg_df = long_df.groupBy("order_dow", "order_hour_of_day", "category") \
                        .agg(F.sum("items_count").alias("items_count"))\
                        .orderBy("order_hour_of_day", "category")

        # Rename for clarity
        agg_df = agg_df.withColumnRenamed("order_dow", "day_of_week") \
                       .withColumnRenamed("order_hour_of_day", "hour_of_day")

        # ---- Write to processed folder ----
        output_dir = os.path.join(PROCESSED_DATA_PATH, f"orders_{day}")
        agg_df.coalesce(1).write.option("header", True).mode("overwrite").csv(output_dir)

        print(f"Processed day {day} → {output_dir}")

        r.set(REDIS_KEY, day)
    aggregate_all_processed(spark)

    spark.stop()

if __name__ == "__main__":
    process_incremental_data()

