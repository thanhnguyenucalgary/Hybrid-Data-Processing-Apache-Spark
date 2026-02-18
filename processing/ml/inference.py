from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
import sys
import os

def main():
    if len(sys.argv) != 4:
        print("Usage: python3 inference.py <day_of_week> <hour_of_day> <category>")
        sys.exit(1)

    day_of_week = int(sys.argv[1])
    hour_of_day = int(sys.argv[2])
    category = sys.argv[3]

    spark = SparkSession.builder \
        .appName("OrderPredictionInference") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2") \
        .getOrCreate()

    input_df = spark.createDataFrame(
        [(day_of_week, hour_of_day, category)],
        ["day_of_week", "hour_of_day", "category"]
    )

    # Load saved linear regression model
    #Check path processing/ml/model
    if not os.path.exists("processing/ml/model"):
        print("Model path not found: processing/ml/model")
        spark.stop()
        return
    model = PipelineModel.load("processing/ml/model")


    # Make prediction
    prediction_row = model.transform(input_df).select("prediction").collect()
    if prediction_row:
        prediction = prediction_row[0][0]
        print(f"Predicted total_count: {prediction}")
    else:
        print("Prediction failed: no result returned")

    spark.stop()


if __name__ == "__main__":
    main()
