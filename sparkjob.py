from pyspark.sql import SparkSession
from pyspark.sql.functions import expr, sum as Fsum, col

spark = SparkSession.builder \
    .appName("AggregateOrders") \
    .config("spark.driver.host", "127.0.0.1") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2") \
    .getOrCreate()
    

# List of all raw CSVs for each day
csv_files = [f"part1/data/raw/{i}/orders_{i}.csv" for i in range(7)]

# Read all CSVs together
df = spark.read.option("header", True).csv(csv_files, inferSchema=True)

# Identify category columns
category_cols = [c for c in df.columns if c not in ['order_id', 'order_dow', 'order_hour_of_day', 'days_since_prior_order']]

# Convert wide to long format
exprs = ",".join([f"'{c}', `{c}`" for c in category_cols])
long_df = df.select(
    "order_dow",
    "order_hour_of_day",
    expr(f"stack({len(category_cols)}, {exprs}) as (category, items_count)")
)

# Aggregate items_count by day, hour, category
agg_df = long_df.groupBy("order_dow", "order_hour_of_day", "category") \
                .agg(Fsum("items_count").alias("items_count")) \
                .orderBy("order_dow", "order_hour_of_day", "category")

# Rename columns
agg_df = agg_df.withColumnRenamed("order_dow", "day_of_week") \
               .withColumnRenamed("order_hour_of_day", "hour_of_day")

# Save as single CSV
#
agg_df.coalesce(1).write.option("header", True).mode("overwrite").csv("processing/full/data/processed/orders.csv")


spark.stop()