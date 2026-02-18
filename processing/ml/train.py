
from pyspark.sql import SparkSession
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml import Pipeline
from pyspark.sql.functions import col
import os
import shutil
from pyspark import SparkConf

def main():
    conf = SparkConf()
    conf.set("spark.driver.host", "127.0.0.1")
    conf.set("spark.driver.bindAddress", "127.0.0.1")
    # Add this to prevent Hadoop/File commit errors on local Mac execution
    conf.set("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")

    spark = SparkSession.builder \
        .appName("TrainOrderPredictionModel") \
        .config(conf=conf) \
        .getOrCreate()

    input_path = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/processing/incremental/data/orders.csv/"
    if not os.path.exists(input_path):
        print(f"File not found: {input_path}")
        spark.stop()
        return
    print(f"Reading training data from: {input_path}")


    print(f"Reading training data from folder: {input_path}")

    df = spark.read.csv(
    input_path,
    header=True,
    inferSchema=True
)


    # Ensure correct types
    df = df.withColumn("day_of_week", col("day_of_week").cast("integer")) \
           .withColumn("hour_of_day", col("hour_of_day").cast("integer")) \
           .withColumn("items_count", col("items_count").cast("integer"))
    #Print the length of the dataframe
    print(f"Total records in training data: {df.count()}")
    # ML pipeline
    category_indexer = StringIndexer(inputCol="category", outputCol="category_index")
    category_encoder = OneHotEncoder(inputCols=["category_index"], outputCols=["category_vec"])
    assembler = VectorAssembler(
        inputCols=["day_of_week", "hour_of_day", "category_vec"],
        outputCol="features"
    )
    
    # Use Linear Regression instead of Random Forest
    lr = LinearRegression(featuresCol="features", labelCol="items_count")
    pipeline = Pipeline(stages=[category_indexer, category_encoder, assembler, lr])

    # Train model
    model = pipeline.fit(df)
    

    # Save model
    # output_model_path = "processing/ml/model/"
    output_model_path = "/Users/chithanhnguyen/Desktop/SENG 550/Assignment 3/processing/ml/model/"
    if os.path.exists(output_model_path):
        shutil.rmtree(output_model_path)
    model.save(output_model_path)

    print(f"Linear Regression model trained and saved to {output_model_path}")
    

    spark.stop()

if __name__ == "__main__":
    main()
