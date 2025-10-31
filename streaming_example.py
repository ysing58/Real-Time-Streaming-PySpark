from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Initialize Spark Session for Structured Streaming
spark = (
    SparkSession.builder
    .appName("Real-Time Streaming PySpark Example")
    .config("spark.sql.shuffle.partitions", "200")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Define schema for incoming JSON messages
schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("region", StringType(), True),
])

# Source: read from a socket (for demo). Replace with Kafka in real use.
raw_stream = (
    spark.readStream
        .format("socket")
        .option("host", "localhost")
        .option("port", 9999)
        .load()
)

# Parse incoming JSON and apply lightweight validations
parsed = (
    raw_stream.select(from_json(col("value"), schema).alias("data"))
    .select("data.*")
    .where(col("amount").isNotNull())
)

# Simple aggregation: revenue by region in tumbling windows
from pyspark.sql.functions import window, sum as _sum

agg = (
    parsed
    .withWatermark("event_time", "5 minutes")
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("region")
    )
    .agg(_sum("amount").alias("total_amount"))
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("region"),
        col("total_amount")
    )
)

# Sink: write to console (append mode)
query = (
    agg.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .trigger(processingTime="30 seconds")
        .start()
)

print("Streaming query started. Use netcat to send JSON lines to localhost:9999")
print("Example: echo '{\"event_id\":\"e1\",\"customer_id\":\"c1\",\"amount\":10.5,\"event_time\":\"2025-01-01T00:00:00\",\"region\":\"US\"}' | nc -N localhost 9999")

query.awaitTermination() h
