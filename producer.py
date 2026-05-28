from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import time

print("="*60)
print("SPARK STREAMING FRAUD DETECTOR")
print("="*60)

# Create Spark session
spark = SparkSession.builder \
    .appName("FraudDetection") \
    .config("spark.sql.streaming.checkpointLocation", "./checkpoint") \
    .master("local[*]") \
    .getOrCreate()

print("✅ Spark session created")

# Define schema
schema = StructType([
    StructField("card_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("location", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("status", StringType(), True),
    StructField("unix_time", DoubleType(), True)
])

# Read from Kafka
print("📡 Connecting to Kafka topic 'transactions'...")

try:
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "transactions") \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    print("✅ Connected to Kafka")
except Exception as e:
    print(f"❌ Failed to connect: {e}")
    print("\nMake sure Kafka is running!")
    exit(1)

# Parse JSON
parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# Add timestamp column
parsed_df = parsed_df.withColumn("event_time", from_unixtime(col("unix_time")).cast(TimestampType()))

# Detect fraud using sliding window
fraud_alerts = parsed_df \
    .withWatermark("event_time", "1 minutes") \
    .groupBy(
        window(col("event_time"), "30 seconds"),
        col("card_id")
    ) \
    .agg(
        sum("amount").alias("total_amount"),
        count(when(col("status") == "fail", 1)).alias("fail_count"),
        count(when(col("status") == "success", 1)).alias("success_count"),
        collect_list("location").alias("locations")
    ) \
    .filter(
        (col("fail_count") >= 2) | 
        (col("total_amount") > 10000) |
        (col("success_count") >= 2)
    ) \
    .withColumn("fraud_score", 
        when(col("fail_count") >= 2, lit(0.85))
        .when(col("total_amount") > 10000, lit(0.90))
        .otherwise(lit(0.70))
    )

# Prepare output
output = fraud_alerts.select(
    col("card_id"),
    col("total_amount"),
    col("fraud_score"),
    col("fail_count"),
    col("success_count"),
    concat_ws(", ", col("locations")).alias("locations"),
    current_timestamp().alias("alert_time")
)

# Write to console (for debugging)
console_query = output.writeStream \
    .outputMode("update") \
    .format("console") \
    .trigger(processingTime="5 seconds") \
    .start()

# Write to Kafka for dashboard
kafka_query = output.select(
    to_json(struct(
        col("card_id"),
        col("total_amount"),
        col("fraud_score"),
        col("fail_count"),
        col("success_count"),
        col("locations"),
        col("alert_time")
    )).alias("value")
).writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "fraud_alerts") \
    .option("checkpointLocation", "./checkpoint_kafka") \
    .outputMode("update") \
    .trigger(processingTime="5 seconds") \
    .start()

print("\n" + "="*60)
print("✅ FRAUD DETECTION ACTIVE")
print("="*60)
print("Monitoring for:")
print("  - 2+ failures in 30 seconds")
print("  - Transaction amount > $10,000")
print("  - Multiple successes in 30 seconds")
print("\nAlerts will appear above and in dashboard")
print("="*60 + "\n")

# Wait for termination
spark.streams.awaitAnyTermination()
