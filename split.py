from pyspark.sql import SparkSession
import os
import shutil

# Create Spark Session
spark = SparkSession.builder \
    .appName("SplitDataByDOW") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .getOrCreate()

# Load dataset
df = spark.read.csv("orders.csv.csv", header=True, inferSchema=True)

# Output base folder
base_folder = "part1/data/raw"

# Ensure base folder exists
os.makedirs(base_folder, exist_ok=True)

# Split by day_of_week and save as orders_0.csv ... orders_6.csv
for day_of_week in range(7):
    temp_folder = os.path.join(base_folder, f"temp_{day_of_week}")
    

    final_dir = os.path.join(base_folder, f"{day_of_week}")
    # final_file = os.path.join(base_folder, f"{day_of_week}/orders_{day_of_week}.csv")
    os.makedirs(final_dir, exist_ok=True)
    final_file = os.path.join(final_dir, f"orders_{day_of_week}.csv")
    
    # Write filtered DataFrame to temporary folder
    (df.filter(df.order_dow == day_of_week)
       .coalesce(1)  # ensure a single CSV
       .write
       .option("header", True)
       .mode("overwrite")
       .csv(temp_folder))
    
    # Find the auto-generated CSV and rename it
    temp_csv = [f for f in os.listdir(temp_folder) if f.endswith(".csv")][0]
    shutil.move(os.path.join(temp_folder, temp_csv), final_file)
    
    # Remove temporary folder
    shutil.rmtree(temp_folder)

spark.stop()
