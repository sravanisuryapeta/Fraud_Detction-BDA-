from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import time

print("="*60)
print("SPARK FRAUD DETECTOR")
print("="*60)

# Create Spark session
spark = SparkSession.builder \
    .appName("RealTimeFraudDetection") \
    .config("spark.sql.streaming.checkpointLocation", "checkpoint") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.streaming.stopGracefullyOnShutdown", "true") \
    .getOrCreate()

print("✅ Spark session created")

# Define schema
transaction_schema = StructType([
    StructField("card_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("location", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("status", StringType(), True),
    StructField("unix_time", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# Read from Kafka
print("📡 Connecting to Kafka...")
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# Parse JSON
json_df = df.select(from_json(col("value").cast("string"), transaction_schema).alias("data")).select("data.*")
json_df = json_df.withColumn("event_time", from_unixtime(col("unix_time")).cast(TimestampType()))

print("✅ Connected to Kafka topic 'transactions'")

# Detect fraud patterns
fraud_df = json_df \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("card_id")
    ) \
    .agg(
        count(when(col("status") == "fail", 1)).alias("fail_count"),
        count(when(col("status") == "success", 1)).alias("success_count"),
        sum("amount").alias("total_amount"),
        collect_list("location").alias("locations")
    ) \
    .filter(
        (col("fail_count") >= 2) | 
        (col("total_amount") > 10000) |
        (col("success_count") >= 3)
    )

# Add fraud score
fraud_df = fraud_df.withColumn(
    "fraud_score",
    when(col("fail_count") >= 3, 0.95)
    .when(col("fail_count") >= 2, 0.85)
    .when(col("total_amount") > 10000, 0.90)
    .when(col("success_count") >= 3, 0.75)
    .otherwise(0.5)
)

# Format output
output_df = fraud_df.select(
    col("card_id"),
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("fail_count"),
    col("success_count"),
    col("total_amount"),
    col("fraud_score"),
    concat_ws(", ", col("locations")).alias("locations")
)

# Write to console (for debugging)
console_query = output_df.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

# Write to Kafka for dashboard
kafka_query = output_df.select(
    to_json(struct(
        col("card_id"),
        col("total_amount"),
        col("fraud_score"),
        col("fail_count"),
        col("success_count"),
        col("locations"),
        current_timestamp().alias("timestamp")
    )).alias("value")
).writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "fraud_alerts") \
    .option("checkpointLocation", "checkpoint_kafka") \
    .outputMode("append") \
    .trigger(processingTime="5 seconds") \
    .start()

print("\n" + "="*60)
print("✅ FRAUD DETECTION SYSTEM ACTIVE")
print("="*60)
print("Monitoring for:")
print("  • 2+ failures in 1 minute")
print("  • Total amount > $10,000")
print("  • 3+ successes in 1 minute")
print("\nAlerts will appear in console and dashboard")
print("="*60 + "\n")

# Wait for both queries
spark.streams.awaitAnyTermination()