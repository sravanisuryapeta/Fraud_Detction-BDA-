from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import BinaryClassificationEvaluator
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

class MLFraudDetector:
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("MLFraudDetection") \
            .getOrCreate()
        
        self.model = None
        self.pipeline = None
        
    def engineer_features(self, df):
        """Create features for ML model"""
        # Time-based features
        df = df.withColumn("hour", hour(col("event_time")))
        df = df.withColumn("day_of_week", dayofweek(col("event_time")))
        df = df.withColumn("is_weekend", when(col("day_of_week").isin([1, 7]), 1).otherwise(0))
        
        # Transaction features
        df = df.withColumn("amount_log", log1p(col("amount")))
        df = df.withColumn("is_high_amount", when(col("amount") > 1000, 1).otherwise(0))
        
        # Velocity features (requires window operations)
        window_spec = Window.partitionBy("card_id").orderBy("event_time")
        df = df.withColumn("transactions_1min", 
                          count("*").over(window_spec.rangeBetween(-60, 0)))
        df = df.withColumn("amount_rolling_avg", 
                          avg("amount").over(window_spec.rangeBetween(-300, 0)))
        
        # Merchant category features (simplified)
        df = df.withColumn("is_high_risk_merchant",
                          when(col("merchant").isin(["Electronics", "Jewelry", "Gambling"]), 1).otherwise(0))
        
        return df
    
    def prepare_features(self, df):
        """Select and assemble features for ML model"""
        feature_cols = [
            "amount_log", "hour", "is_weekend", "is_high_amount",
            "transactions_1min", "amount_rolling_avg", "is_high_risk_merchant"
        ]
        
        # Handle nulls
        for col_name in feature_cols:
            df = df.withColumn(col_name, coalesce(col(col_name), lit(0)))
        
        assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
        scaler = StandardScaler(inputCol="features", outputCol="scaled_features",
                               withStd=True, withMean=True)
        
        return assembler, scaler, feature_cols
    
    def train_model(self, training_data_path='historical_transactions.csv'):
        """Train Random Forest model on historical data"""
        print("Loading historical transaction data...")
        
        # Load data (you can replace with your own dataset)
        df = self.spark.read.csv(training_data_path, header=True, inferSchema=True)
        
        # Engineer features
        df = self.engineer_features(df)
        
        # Prepare features
        assembler, scaler, feature_cols = self.prepare_features(df)
        
        # Create label (1 for fraud, 0 for legitimate)
        df = df.withColumn("label", when(col("is_fraud") == True, 1).otherwise(0))
        
        # Build Random Forest model
        rf = RandomForestClassifier(
            featuresCol="scaled_features",
            labelCol="label",
            numTrees=100,
            maxDepth=10,
            seed=42
        )
        
        # Create pipeline
        self.pipeline = Pipeline(stages=[assembler, scaler, rf])
        
        # Split data
        train_data, test_data = df.randomSplit([0.7, 0.3], seed=42)
        
        # Train model
        print("Training Random Forest model...")
        self.model = self.pipeline.fit(train_data)
        
        # Evaluate model
        predictions = self.model.transform(test_data)
        evaluator = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
        auc = evaluator.evaluate(predictions)
        
        print(f"Model trained successfully!")
        print(f"Area under ROC curve: {auc:.3f}")
        
        # Feature importance
        rf_model = self.model.stages[-1]
        importance = rf_model.featureImportances
        print("\nFeature Importances:")
        for idx, col_name in enumerate(feature_cols):
            print(f"  {col_name}: {importance[idx]:.3f}")
        
        # Save model
        self.model.write().overwrite().save("fraud_model")
        print("\nModel saved to 'fraud_model' directory")
        
        return self.model
    
    def predict_streaming(self, df):
        """Apply trained model to streaming data"""
        if self.model is None:
            raise Exception("Model not trained. Call train_model() first.")
        
        # Engineer features
        df = self.engineer_features(df)
        
        # Make predictions
        predictions = self.model.transform(df)
        
        # Add fraud probability and flag
        predictions = predictions.withColumn(
            "fraud_probability",
            col("probability").getItem(1)
        ).withColumn(
            "is_fraud_ml",
            when(col("fraud_probability") > 0.7, True).otherwise(False)
        )
        
        return predictions

# Integration with existing fraud detection pipeline
def integrate_ml_with_streaming():
    """Combine ML model with rule-based detection"""
    ml_detector = MLFraudDetector()
    
    # Load existing model or train new one
    try:
        ml_detector.model = ml_detector.spark.read.format("parquet").load("fraud_model")
        print("Loaded existing ML model")
    except:
        print("No existing model found. Training new model...")
        ml_detector.train_model()
    
    # Read stream from Kafka
    df = ml_detector.spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "transactions") \
        .load()
    
    # Parse JSON
    transaction_schema = StructType([
        StructField("card_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("location", StringType(), True),
        StructField("merchant", StringType(), True),
        StructField("status", StringType(), True),
        StructField("unix_time", DoubleType(), True)
    ])
    
    df = df.select(from_json(col("value").cast("string"), transaction_schema).alias("data")).select("data.*")
    df = df.withColumn("event_time", from_unixtime(col("unix_time")).cast(TimestampType()))
    
    # Get ML predictions
    predictions = ml_detector.predict_streaming(df)
    
    # Combine with rule-based detection
    final_predictions = predictions.withColumn(
        "final_fraud_score",
        when(col("fraud_probability") > 0.7, col("fraud_probability"))
        .when(col("status") == "fail", col("fraud_probability") * 0.8 + 0.2)
        .otherwise(col("fraud_probability") * 0.3)
    ).withColumn(
        "is_fraud_final",
        col("final_fraud_score") > 0.7
    )
    
    # Filter for fraud
    fraud_alerts = final_predictions.filter(col("is_fraud_final") == True)
    
    # Select relevant columns for output
    output = fraud_alerts.select(
        "card_id",
        "amount",
        "location",
        "merchant",
        "final_fraud_score",
        "fraud_probability",
        "transactions_1min",
        "event_time"
    )
    
    # Write to Kafka for downstream systems
    output.select(
        to_json(struct("*")).alias("value")
    ).writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("topic", "ml_fraud_alerts") \
        .option("checkpointLocation", "checkpoint_ml") \
        .outputMode("append") \
        .start()
    
    # Also output to console for debugging
    query = output.writeStream \
        .outputMode("append") \
        .format("console") \
        .trigger(processingTime="5 seconds") \
        .start()
    
    query.awaitTermination()

if __name__ == "__main__":
    # Generate synthetic training data if needed
    def generate_training_data():
        # This would create realistic historical data
        pass
    
    # Run ML detection
    integrate_ml_with_streaming()