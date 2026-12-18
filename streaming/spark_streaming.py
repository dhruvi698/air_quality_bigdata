from pyspark.sql import SparkSession
from pyspark.sql.functions import (col,from_json,to_timestamp,month)
from pyspark.sql.types import (StructType,StructField,StringType,DoubleType)
import pandas as pd
import joblib

# 1. CREATE SPARK SESSION

spark = (
    SparkSession.builder
    .appName("AirQualityStreaming")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. LOAD TRAINED ML MODEL

MODEL_PATH = "models/pollution_model.joblib"
print()
print("=" * 60)
print("Loading ML model...")
print("=" * 60)
model = joblib.load(MODEL_PATH)
print("ML model loaded successfully!")
print()

# 3. DEFINE KAFKA MESSAGE SCHEMA

schema = StructType([
    StructField("city", StringType(), True),
    StructField("location", StringType(), True),
    StructField("date", StringType(), True),
    StructField("pm25", DoubleType(), True),
    StructField("pm10", DoubleType(), True),
    StructField("o3", DoubleType(), True),
    StructField("no2", DoubleType(), True),
    StructField("so2", DoubleType(), True),
    StructField("co", DoubleType(), True)
])

# 4. READ STREAM FROM KAFKA

raw_stream = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        "localhost:9092"
    )
    .option(
        "subscribe",
        "air_quality"
    )
    .option(
        "startingOffsets",
        "latest"
    )
    .load()
)

# 5. CONVERT KAFKA JSON → SPARK COLUMNS

json_stream = raw_stream.select(
    from_json(
        col("value").cast("string"),
        schema
    ).alias("data")
)

air_quality_stream = json_stream.select(
    "data.*"
)

# 6. VALIDATE DATA

air_quality_stream = (
    air_quality_stream
    .filter(col("pm25").isNotNull())
    .filter(col("pm10").isNotNull())
    .filter(col("o3").isNotNull())
    .filter(col("no2").isNotNull())
    .filter(col("so2").isNotNull())
    .filter(col("co").isNotNull())
)

# 7. CREATE TIMESTAMP AND MONTH

air_quality_stream = (
    air_quality_stream
    .withColumn(
        "timestamp",
        to_timestamp(
            col("date"),
            "yyyy-MM-dd"
        )
    )
    .withColumn(
        "month",
        month(col("timestamp"))
    )
)

# 8. OUTPUT PATHS

HOTSPOT_OUTPUT_PATH = ("data/processed/final_results")
PREDICTION_OUTPUT_PATH = ("data/processed/predictions")
CHECKPOINT_PATH = ("data/processed/checkpoints/ml_stream")

# 9. PROCESS EACH STREAMING BATCH

def process_batch(batch_df, batch_id):

    if len(batch_df.take(1)) == 0:
        return

    print()
    print("=" * 60)
    print(f"Processing Batch {batch_id}")
    print("=" * 60)

    # 9.1 CONVERT CURRENT BATCH TO PANDAS

    pdf = batch_df.select("city","location","date","pm25","pm10","o3","no2","so2","co","month").toPandas()

    # 9.2 PREPARE DATA FOR ML MODEL
    prediction_input = pdf[["pm10","o3","no2","so2","co","month","city","location"]]

    # 9.3 RANDOM FOREST PREDICTION
    pdf["predicted_level"] = model.predict(prediction_input)

    # 9.4 HOTSPOT DETECTION

    hotspot = (
        pdf
        .groupby(
            [
                "city",
                "location"
            ],
            as_index=False
        )
        .agg(
            avg_pm25=("pm25", "mean"),
            max_pm25=("pm25", "max"),
            reading_count=("pm25", "count")
        )
    )

    # 9.5 DETERMINE HOTSPOT STATUS

    hotspot["hotspot_status"] = (
        hotspot["avg_pm25"]
        .apply(
            lambda x:
            "HOTSPOT"
            if x >= 250
            else "NORMAL"
        )
    )

    hotspot["batch_id"] = batch_id

    # 9.6 DISPLAY ML PREDICTIONS

    print()
    print("ML Predictions:")
    print("-" * 60)

    print(
        pdf[
            [
                "city",
                "location",
                "pm25",
                "predicted_level"
            ]
        ].to_string(
            index=False
        )
    )

    # 9.7 DISPLAY HOTSPOT RESULTS

    print()
    print("Hotspot Results:")
    print("-" * 60)

    print(
        hotspot.to_string(
            index=False
        )
    )

    # 9.8 PREPARE PREDICTION DATA FOR PARQUET

    prediction_results = pdf[["city","location","date","pm25","pm10","o3","no2","so2","co","month"]].copy()

    prediction_results["batch_id"] = (batch_id)

    # 9.9 CONVERT PREDICTIONS TO SPARK DATAFRAME

    prediction_df = spark.createDataFrame(prediction_results)

    # 9.10 SAVE ML PREDICTIONS TO PARQUET

    (
        prediction_df
        .write
        .mode("append")
        .partitionBy("batch_id")
        .parquet(
            PREDICTION_OUTPUT_PATH
        )
    )

    # 9.11 CONVERT HOTSPOT DATA TO SPARK DATAFRAME

    hotspot_df = spark.createDataFrame(
        hotspot
    )

    # 9.12 SAVE HOTSPOT RESULTS TO PARQUET

    (
        hotspot_df
        .write
        .mode("append")
        .partitionBy("batch_id")
        .parquet(
            HOTSPOT_OUTPUT_PATH
        )
    )

    # 9.13 SUCCESS MESSAGE

    print()
    print("ML predictions saved to Parquet.")
    print("Hotspot results saved to Parquet.")
    print("=" * 60)


# 10. START STRUCTURED STREAMING

query = (
    air_quality_stream
    .writeStream
    .foreachBatch(process_batch)
    .option(
        "checkpointLocation",
        CHECKPOINT_PATH
    )
    .trigger(
        processingTime="5 seconds"
    )
    .start()
)

# 11. KEEP STREAMING APPLICATION RUNNING

query.awaitTermination()